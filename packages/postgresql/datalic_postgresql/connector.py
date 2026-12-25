"""
PostgreSQL connector — wraps asyncpg with datalic-db-core unified interface.


Enhanced with queries from: crystaldba/postgres-mcp, call518/MCP-PostgreSQL-Ops
"""

from __future__ import annotations

import json
import logging
import re
import time
from typing import Any, Optional
from urllib.parse import quote_plus

import asyncpg

from datalic_db_core.row_cap import cap_rows
from datalic_db_core import (
    CONSTRAINT_CHECK,
    CONSTRAINT_FOREIGN_KEY,
    CONSTRAINT_PRIMARY_KEY,
    CONSTRAINT_UNIQUE,
    ColumnInfo,
    ColumnRole,
    ColumnStats,
    ConstraintInfo,
    DatabaseStats,
    ExplainResult,
    IndexInfo,
    KILL_MODE_CANCEL,
    KILL_MODE_TERMINATE,
    KILL_MODES,
    LockInfo,
    QueryResponse,
    RunningQuery,
    SchemaResponse,
    SlowQuery,
    TableStats,
    classify_result_columns_sql,
    normalize_type,
)
from datalic_db_core import AccessDenied, decimals_to_numbers, validate_subject
from datalic_db_core.security import validate_identifier, quote_identifier
from datalic_db_core.read_guard import ReadOnlyStatement
from datalic_postgresql.read_guard import enforce_pg_read_only
from datalic_db_core import BaseSQLColumnStatsMixin, BaseSQLCohortMixin

from datalic_postgresql.writeback import PostgresWriteMixin

from datalic_postgresql.prep import PostgresPrepMixin
from datalic_postgresql.prep_native import PostgresPrepNativeMixin
from datalic_postgresql.objects import (
    PostgresObjectDDLMixin,
    PostgresObjectListMixin,
    PostgresObjectSearchMixin,
)
from datalic_postgresql.rowwrite import PostgresRowWriteMixin
from datalic_postgresql.access_policy import PostgresAccessPolicyMixin
from datalic_postgresql.vector_search import PostgreSQLVectorSearchMixin
from datalic_postgresql.metrics import PostgresMetricCompilerMixin

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# pgvector — per-connection capability of postgresql (no separate DatabaseType)
# ---------------------------------------------------------------------------

# One lookup used both for the per-pool detection and the per-connection
# codec registration: extension version + the schema it was installed into
# (set_type_codec must name the type's schema, which is usually but not
# necessarily "public").
_PGVECTOR_EXTENSION_QUERY = (
    "SELECT e.extversion, n.nspname "
    "FROM pg_extension e JOIN pg_namespace n ON n.oid = e.extnamespace "
    "WHERE e.extname = 'vector'"
)

# Index opclass → distance metric. The metric is read from the index that
# actually exists on the column — never guessed — because pgvector only
# uses an index when the query's operator matches the index's opclass.
_PGVECTOR_OPCLASS_METRIC: dict[str, str] = {
    "vector_l2_ops": "l2",
    "vector_cosine_ops": "cosine",
    "vector_ip_ops": "ip",
}

# Metric → pgvector operator. All three order ascending (smaller = closer):
# <-> is L2 distance, <=> is cosine distance, <#> is negative inner
# product — so the result's score_kind is always "distance".
_PGVECTOR_METRIC_OPERATOR: dict[str, str] = {
    "l2": "<->",
    "cosine": "<=>",
    "ip": "<#>",
}

# Structured metadata-filter operators vector_search accepts. Anything
# outside this vocabulary is refused (fail closed) rather than run
# unfiltered or guessed at.
_VECTOR_FILTER_COMPARATORS: dict[str, str] = {
    "$gt": ">",
    "$gte": ">=",
    "$lt": "<",
    "$lte": "<=",
    "$ne": "<>",
}

_VECTOR_DIM_RE = re.compile(r"vector\((\d+)\)\Z")


def parse_vector_dimension(native_type: str) -> int | None:
    """Return the dimension from a ``vector(<dim>)`` native type string.

    ``describe_table`` reports pgvector columns as ``vector(3)``; the
    dimension-mismatch check upstream compares an embedding's length
    against this value. Returns None for a dimensionless ``vector`` column
    or a non-vector type.
    """
    match = _VECTOR_DIM_RE.fullmatch(native_type.strip())
    return int(match.group(1)) if match else None


def _encode_vector(value: Any) -> str:
    """Encode a ``list[float]`` as pgvector's text literal ``[1.0,2.0]``."""
    if isinstance(value, str):
        # Already a literal (caller composed it) — pass through.
        return value
    return "[" + ",".join(str(float(v)) for v in value) + "]"


def _decode_vector(value: str) -> list[float]:
    """Decode pgvector's text literal ``[1.0,2.0]`` to ``list[float]``."""
    inner = value.strip()[1:-1].strip()
    if not inner:
        return []
    return [float(part) for part in inner.split(",")]


# Strict shape for the tenant GUC name execute_rls sets: a dotted
# two-part identifier like ``app.tenant_id`` (custom GUCs must be dotted;
# an undotted name could collide with a built-in server setting). The
# name is validated, never quoted-and-trusted — anything outside this
# shape is refused (fail closed). It is still only ever sent to the
# server as a bound parameter of set_config, never spliced into SQL.
_TENANT_GUC_RE = re.compile(r"[a-z_][a-z0-9_]*\.[a-z_][a-z0-9_]*\Z")


def _enforce_pg_read_only(query: str) -> ReadOnlyStatement:
    """Block anything but one read statement on the connector's read path.

    Runs db-core's AST guard with the Postgres dialect and this package's
    side-effecting function list (``read_guard.SIDE_EFFECT_FUNCTIONS``:
    sequence mutation, advisory locks, NOTIFY, pg_sleep, backend kills,
    large-object and file access, dblink). The agent-coupled
    ``exec_postgres`` tool runs the same guard, so a caller that drives
    the connector directly (an SDK path with no agent) is blocked
    identically. Raises ``ValueError`` (``ReadOnlyQueryError``); returns
    the parsed statement so callers can reuse the tree.

    The database is asked to enforce the same promise too: every read
    path runs inside a ``READ ONLY`` transaction.
    """
    return enforce_pg_read_only(query)


class PostgreSQLConnector(
    PostgresWriteMixin,
    PostgresPrepMixin,
    PostgresPrepNativeMixin,
    PostgresObjectListMixin,
    PostgresObjectDDLMixin,
    PostgresObjectSearchMixin,
    PostgresRowWriteMixin,
    PostgresAccessPolicyMixin,
    PostgreSQLVectorSearchMixin,
    PostgresMetricCompilerMixin,
    BaseSQLColumnStatsMixin,
    BaseSQLCohortMixin,
):
    """
    Full-featured PostgreSQL connector.

    Implements: DatabaseConnector, SupportsExplain, SupportsIndexes,
    SupportsTableStats, SupportsDDL, SupportsSlowQueries,
    SupportsRunningQueries, SupportsLocks, SupportsKillQuery,
    SupportsSample, SupportsObjectList
    """

    database_type = "postgresql"

    DEFAULT_MIN_POOL = 2
    DEFAULT_MAX_POOL = 10
    DEFAULT_TIMEOUT = 120.0

    def __init__(self, config: dict[str, Any]) -> None:
        self.config = config
        self._pool: asyncpg.Pool | None = None
        self._schema = config.get("schema", "public")
        # pgvector is a per-connection capability of postgresql, not a
        # separate database type: detected on connect, None when absent.
        self._pgvector_version: str | None = None

    # =========================================================================
    # Connection
    # =========================================================================

    async def connect(self) -> None:
        if self._pool is not None:
            return
        self._pool = await asyncpg.create_pool(**self._pool_kwargs())
        try:
            await self._on_connected()
        except Exception:
            # A flavor's post-connect verification failed (e.g. a required
            # extension is missing). Tear the pool down so the connector is
            # left cleanly disconnected, then surface the error.
            await self.disconnect()
            raise

    #: The session time zone (``None``: the server's default). A wire-compatible flavor that rejects the
    #: ``timezone`` startup parameter sets this to None.
    SESSION_TIMEZONE: Optional[str] = "UTC"

    def _pool_kwargs(self) -> dict[str, Any]:
        """Build the keyword set passed to ``asyncpg.create_pool``.

        Split out of :meth:`connect` so Postgres-wire-compatible flavors
        (Supabase, Neon, …) can adjust connection presets — DSN options,
        statement-cache behavior, connect timeout — without re-implementing
        pool setup. The base implementation reproduces plain-Postgres
        behavior exactly.
        """
        host = self.config.get("host", "localhost")
        port = self.config.get("port", 5432)
        database = self.config.get("database", "postgres")
        user = self.config.get("user") or self.config.get("username", "postgres")
        password = (self.config.get("password") or "").strip()

        dsn = f"postgresql://{quote_plus(user)}:{quote_plus(password)}@{host}:{port}/{database}"
        ssl = self.config.get("ssl", "prefer")
        ssl_ctx: Any = None if ssl == "disable" else ssl
        if ssl in ("verify-full", "verify-ca") and self.config.get("tls_server_name"):
            # Through an SSH tunnel asyncpg dials 127.0.0.1; check the certificate against the real host instead.
            from datalic_db_core.tls import named_context

            ssl_ctx = named_context(self.config["tls_server_name"], self.config.get("ssl_ca") or None,
                                    check_hostname=ssl == "verify-full")

        kwargs: dict[str, Any] = {
            "dsn": dsn,
            "min_size": self.config.get("min_pool_size", self.DEFAULT_MIN_POOL),
            "max_size": self.config.get("max_pool_size", self.DEFAULT_MAX_POOL),
            "command_timeout": self.config.get("command_timeout", self.DEFAULT_TIMEOUT),
            "ssl": ssl_ctx,
            "init": self._init_connection,
        }
        if self.SESSION_TIMEZONE:
            # asyncpg hands every timestamptz back in UTC. A session in the server's own zone (say Europe/London)
            # buckets a date at local midnight — date_trunc('month', a_date) is 2026-09-01 00:00+01 — which comes
            # back as 2026-08-31T23:00:00Z: the month shows as August. Reading and bucketing in one zone keeps the
            # buckets on their own dates, and every plan of a question sees the same boundaries on any computer.
            kwargs["server_settings"] = {"timezone": self.SESSION_TIMEZONE}
        return kwargs

    async def _init_connection(self, conn: asyncpg.Connection) -> None:
        """Per-connection setup, run by the pool for every new connection.

        Registers the pgvector codec when the server has the extension so
        vector values round-trip as ``list[float]`` instead of raw text.
        The lookup runs per connection (not per pool) because the pool
        opens its first connections before :meth:`_on_connected` has had a
        chance to detect anything.
        """
        row = await conn.fetchrow(_PGVECTOR_EXTENSION_QUERY)
        if row is not None:
            await conn.set_type_codec(
                "vector",
                schema=row["nspname"],
                encoder=_encode_vector,
                decoder=_decode_vector,
                format="text",
            )

    async def _on_connected(self) -> None:
        """Post-connect hook, run once right after the pool is created.

        Flavors override this to verify server-side requirements (e.g.
        TimescaleDB checks its extension is installed). The base detects
        the pgvector extension: when present, the connection gains the
        ``vector_search`` method as an *instance* attribute, so the
        ``isinstance(conn, SupportsVectorSearch)`` gate flips per
        connection — plain-Postgres connections never pass it. A raise
        here rolls the connect back: :meth:`connect` closes the pool and
        re-raises.
        """
        async with self._pool.acquire() as conn:
            row = await conn.fetchrow(_PGVECTOR_EXTENSION_QUERY)
        if row is not None:
            self._pgvector_version = str(row["extversion"])
            # Instance (not class) attribute on purpose: runtime_checkable
            # Protocol isinstance checks look the member up statically, so
            # a class-level method or property would advertise vector
            # search on every Postgres connection. Present-on-detection is
            # exactly the per-connection capability the design asks for.
            self.vector_search = self._vector_search
        else:
            self._pgvector_version = None
            self.__dict__.pop("vector_search", None)

    @property
    def has_pgvector(self) -> bool:
        """True when the connected server has the pgvector extension."""
        return self._pgvector_version is not None

    async def disconnect(self) -> None:
        if self._pool:
            await self._pool.close()
            self._pool = None

    async def test_connection(self) -> bool:
        try:
            if not self._pool:
                await self.connect()
            async with self._pool.acquire() as conn:
                await conn.fetchval("SELECT 1")
            return True
        except Exception:
            return False

    # =========================================================================
    # Schema (required)
    # =========================================================================

    async def list_tables(self, schema: str | None = None) -> list[dict[str, str]]:
        """Return tables with their schema-qualified canonical form.

        Postgres connections may target a non-default schema (the
        upload pipeline puts data outside ``public``). Returning just
        the bare name forced callers to guess what would happen on a
        qualified-lookup miss — surfacing the qualified form directly
        in the result stops the guess at the source.

        Return-item shape:
            {"name": "<bare>", "schema": "<schema>",
             "fully_qualified": '"<schema>"."<bare>"'}

        Quoting matches the SQL family default — ANSI double-quote on
        identifiers — which Postgres accepts in every SELECT, JOIN,
        COPY, and DDL clause. The string in ``fully_qualified`` is
        ready to drop verbatim into an ``exec_postgres`` call.

        Consumers that only need bare names extract ``item["name"]`` —
        the agent's tool body, cross-DB tool, and the MCP server's
        wire-contract boundary all do this at the point of use.
        """
        schema = schema or self._schema
        async with self._pool.acquire() as conn:
            rows = await conn.fetch(
                "SELECT table_name FROM information_schema.tables "
                "WHERE table_schema = $1 AND table_type IN ('BASE TABLE', 'VIEW') "
                "ORDER BY table_name",
                schema,
            )
            return [
                {
                    "name": r["table_name"],
                    "schema": schema,
                    "fully_qualified": f'"{schema}"."{r["table_name"]}"',
                }
                for r in rows
            ]

    async def describe_table(self, table: str, schema: str | None = None) -> SchemaResponse:
        schema = schema or self._schema
        validate_identifier(table, "table name")
        validate_identifier(schema, "schema name")
        async with self._pool.acquire() as conn:
            col_rows = await conn.fetch(
                """
                SELECT c.column_name, c.data_type, c.is_nullable,
                       c.column_default, c.character_maximum_length,
                       c.numeric_precision, c.numeric_scale,
                       pgd.description
                FROM information_schema.columns c
                LEFT JOIN pg_catalog.pg_statio_all_tables st
                    ON c.table_schema = st.schemaname AND c.table_name = st.relname
                LEFT JOIN pg_catalog.pg_description pgd
                    ON pgd.objoid = st.relid AND pgd.objsubid = c.ordinal_position
                WHERE c.table_schema = $1 AND c.table_name = $2
                ORDER BY c.ordinal_position
                """,
                schema, table,
            )

            pk_rows = await conn.fetch(
                """
                SELECT a.attname FROM pg_index i
                JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = ANY(i.indkey)
                JOIN pg_class c ON c.oid = i.indrelid
                JOIN pg_namespace n ON n.oid = c.relnamespace
                WHERE i.indisprimary AND n.nspname = $1 AND c.relname = $2
                """,
                schema, table,
            )

            fk_rows = await conn.fetch(
                """
                SELECT kcu.column_name,
                       ccu.table_schema || '.' || ccu.table_name || '.' || ccu.column_name AS ref
                FROM information_schema.table_constraints tc
                JOIN information_schema.key_column_usage kcu
                    ON tc.constraint_name = kcu.constraint_name AND tc.table_schema = kcu.table_schema
                JOIN information_schema.constraint_column_usage ccu
                    ON ccu.constraint_name = tc.constraint_name
                WHERE tc.constraint_type = 'FOREIGN KEY'
                  AND tc.table_schema = $1 AND tc.table_name = $2
                """,
                schema, table,
            )

            # pgvector columns surface as bare "USER-DEFINED" through
            # information_schema; format_type carries the real shape
            # (vector(<dim>)), which the dimension-mismatch check upstream
            # parses via parse_vector_dimension. Only queried when the
            # extension is present — a plain-Postgres describe is unchanged.
            vector_types: dict[str, str] = {}
            if self.has_pgvector:
                vec_rows = await conn.fetch(
                    """
                    SELECT a.attname,
                           format_type(a.atttypid, a.atttypmod) AS vtype
                    FROM pg_attribute a
                    JOIN pg_class c ON c.oid = a.attrelid
                    JOIN pg_namespace n ON n.oid = c.relnamespace
                    JOIN pg_type t ON t.oid = a.atttypid
                    WHERE n.nspname = $1 AND c.relname = $2
                      AND t.typname = 'vector'
                      AND a.attnum > 0 AND NOT a.attisdropped
                    """,
                    schema, table,
                )
                vector_types = {r["attname"]: r["vtype"] for r in vec_rows}

        pks = {r["attname"] for r in pk_rows}
        fks = {r["column_name"]: r["ref"] for r in fk_rows}

        columns = []
        for r in col_rows:
            native = r["data_type"]
            data_type = None
            if r["column_name"] in vector_types:
                # Embedding column: report vector(<dim>). The decoded value
                # is a list[float] (see _init_connection's codec), so the
                # normalized type is "array".
                native = vector_types[r["column_name"]]
                data_type = "array"
            elif r["character_maximum_length"]:
                native = f"{native}({r['character_maximum_length']})"
            elif r["numeric_precision"] and r["numeric_scale"]:
                native = f"{native}({r['numeric_precision']},{r['numeric_scale']})"

            columns.append(ColumnInfo(
                name=r["column_name"],
                data_type=data_type or normalize_type(native),
                native_type=native,
                nullable=r["is_nullable"] == "YES",
                primary_key=r["column_name"] in pks,
                foreign_key=fks.get(r["column_name"]),
                default_value=r["column_default"],
                description=r["description"],
            ))

        # Get row count estimate
        row_count = await self._count_rows(table, schema)

        # self.database_type (not a literal) so Postgres-family flavors
        # (timescaledb, cockroachdb, supabase, neon) report their own type.
        return SchemaResponse(
            name=table, database_type=self.database_type,
            columns=columns, row_count=row_count,
        )

    async def _count_rows(self, table: str, schema: str) -> int | None:
        try:
            async with self._pool.acquire() as conn:
                row = await conn.fetchrow(
                    "SELECT reltuples::bigint AS est FROM pg_class c "
                    "JOIN pg_namespace n ON n.oid = c.relnamespace "
                    "WHERE n.nspname = $1 AND c.relname = $2",
                    schema, table,
                )
                if row and row["est"] > 0:
                    return int(row["est"])
                row = await conn.fetchrow(f'SELECT COUNT(*) FROM "{schema}"."{table}"')
                return int(row[0]) if row else None
        except Exception:
            return None

    # Non-user schemas every Postgres server ships — never part of a
    # user's scope. The per-session pg_temp_* / pg_toast_temp_* schemas are
    # filtered separately by name pattern.
    _SCOPE_SYSTEM_SCHEMAS = ("information_schema", "pg_catalog", "pg_toast")

    async def introspect_scope(self) -> dict:
        """Introspect the connected database's schemas + leaf objects for the
        connection-scope picker (allowed databases + per-table filter).

        Returns the shared IntrospectedObject taxonomy used by every driver.
        A Postgres connection binds exactly one database (asyncpg cannot
        query across databases), so the cross-dialect "database" is that
        single connected database and "schema" maps to a Postgres schema.
        Base tables and views (``information_schema.tables``) and
        materialized views (``pg_matviews``) are emitted as leaf objects.
        System schemas (information_schema, pg_catalog, pg_toast, and the
        per-session pg_temp_* / pg_toast_temp_*) are excluded.

        Foreign tables are tagged ``is_federation_route=True`` — they read
        through to a remote server via postgres_fdw, so an agent seeing one
        in scope knows it crosses a trust boundary.
        """
        await self.connect()
        db_name = self.config.get("database") or "postgres"

        sys_list = "', '".join(self._SCOPE_SYSTEM_SCHEMAS)

        def _schema_pred(col: str) -> str:
            # Static system-schema filter — no user input, no injection risk.
            return (
                f"{col} NOT IN ('{sys_list}') "
                f"AND {col} NOT LIKE 'pg_temp_%' "
                f"AND {col} NOT LIKE 'pg_toast_temp_%'"
            )

        async with self._pool.acquire() as conn:
            schema_rows = await conn.fetch(
                "SELECT schema_name FROM information_schema.schemata "
                f"WHERE {_schema_pred('schema_name')} "
                "ORDER BY schema_name"
            )
            table_rows = await conn.fetch(
                "SELECT table_schema, table_name, table_type "
                "FROM information_schema.tables "
                f"WHERE {_schema_pred('table_schema')} "
                "ORDER BY table_schema, table_name"
            )
            matview_rows = await conn.fetch(
                "SELECT schemaname, matviewname FROM pg_matviews "
                f"WHERE {_schema_pred('schemaname')} "
                "ORDER BY schemaname, matviewname"
            )

        objects: list[dict[str, Any]] = []
        table_count = 0
        for r in table_rows:
            ttype = r["table_type"]
            if ttype == "BASE TABLE":
                obj_type, writable, federation = "table", True, False
            elif ttype == "VIEW":
                obj_type, writable, federation = "view", False, False
            elif ttype == "FOREIGN":
                obj_type, writable, federation = "foreign_table", False, True
            else:
                # LOCAL TEMPORARY and the like — not user-visible scope.
                continue
            if obj_type == "table":
                table_count += 1
            objects.append({
                "database": db_name,
                "schema": r["table_schema"],
                "name": r["table_name"],
                "object_type": obj_type,
                "is_writable_target": writable,
                "is_federation_route": federation,
            })

        for r in matview_rows:
            objects.append({
                "database": db_name,
                "schema": r["schemaname"],
                "name": r["matviewname"],
                "object_type": "materialized_view",
                "is_writable_target": False,
                "is_federation_route": False,
            })

        databases = [{
            "name": db_name,
            "schema_count": len(schema_rows),
            "table_count": table_count,
        }]
        return {"databases": databases, "objects": objects}

    # =========================================================================
    # Query (required)
    # =========================================================================

    async def execute_query(self, *args, **kwargs):
        """Legacy alias for :meth:`execute`, the db-core standard method name.

        Some callers use the older ``execute_query`` name; keep both so
        neither path breaks. Delegates verbatim — same args, same result.
        """
        return await self.execute(*args, **kwargs)

    async def execute(
        self,
        query: str | dict | list,
        max_rows: int = 1000,
        timeout_seconds: int | None = None,
        order_by: str | None = None,
        order_dir: str = "asc",
        offset: int = 0,
    ) -> QueryResponse:
        if not isinstance(query, str):
            raise ValueError("PostgreSQL requires SQL query string")
        # LLM-generated SQL often ends with ";". The subquery wrap below
        # would then produce "SELECT * FROM (...;) AS _q" — a syntax
        # error. Strip the trailing terminator before wrapping.
        query = query.strip()
        while query.endswith(";"):
            query = query[:-1].rstrip()
        statement = _enforce_pg_read_only(query)

        start = time.perf_counter()
        timeout = timeout_seconds or self.DEFAULT_TIMEOUT

        direction = (order_dir or "asc").lower()
        if direction not in ("asc", "desc"):
            raise ValueError(
                f"unknown sort direction: {order_dir!r} (expected 'asc' or 'desc')"
            )

        q = query
        # Only a top-level LIMIT / FETCH caps the result; a LIMIT inside a
        # subquery or a string literal does not (the old substring test
        # skipped the cap for both).
        has_limit = statement.has_row_limit
        # Wrap the user's query in a subquery to bolt on grid-driven ORDER BY /
        # OFFSET and the truncation-detecting LIMIT. Identifier quoting and the
        # ORDER BY / OFFSET spelling are Postgres-dialect and live here, not in
        # the cross-dialect query router. When no
        # sort/offset is requested and the query carries its own LIMIT this is
        # a no-op, preserving the original passthrough behavior.
        if order_by or offset or (max_rows and not has_limit):
            clauses = ""
            if order_by:
                validate_identifier(order_by, "order_by column")
                clauses += f" ORDER BY {quote_identifier(order_by)} {direction.upper()}"
            if max_rows and not has_limit:
                clauses += f" LIMIT {max_rows + 1}"
            if offset:
                clauses += f" OFFSET {int(offset)}"
            q = f"SELECT * FROM ({query}) AS _q{clauses}"

        try:
            async with self._pool.acquire() as conn:
                # Defence in depth: the database itself refuses writes in a
                # READ ONLY transaction, whatever the parser missed. SET
                # LOCAL scopes the timeout to the transaction, so nothing
                # leaks onto the pooled connection.
                async with conn.transaction(readonly=True):
                    await conn.execute(
                        f"SET LOCAL statement_timeout = '{int(timeout * 1000)}'"
                    )
                    rows = await conn.fetch(q)
        except asyncpg.exceptions.QueryCanceledError:
            raise TimeoutError(f"Query exceeded {timeout}s timeout")
        except asyncpg.exceptions.PostgresError as e:
            raise ValueError(f"Query failed: {e}")

        elapsed = int((time.perf_counter() - start) * 1000)

        truncated = max_rows and len(rows) > max_rows
        if truncated:
            rows = rows[:max_rows]

        if rows:
            columns = list(rows[0].keys())
            # NUMERIC / DECIMAL (and SUM / AVG over them) arrive as Decimal,
            # which reached callers as strings ("2698.00"); hand them back as
            # JSON numbers (text only when a float would lose digits).
            data = decimals_to_numbers([dict(r) for r in rows])
        else:
            columns = []
            data = []

        return QueryResponse(
            columns=columns, rows=data, row_count=len(data),
            execution_time_ms=elapsed, database_type=self.database_type,
            query=query, truncated=bool(truncated),
        )

    async def execute_rls(
        self,
        query: str,
        *,
        subject: str,
        tenant_guc: str,
        max_rows: int = 1000,
    ) -> QueryResponse:
        """Run a read with tenancy delegated to the database's own Row-Level
        Security policies (``SupportsAccessPolicy``'s sibling seam for
        databases that enforce isolation themselves).

        One transaction, three steps: ``SELECT set_config($1, $2, true)``
        binds the tenant GUC (``set_config`` with ``is_local=true`` — SET
        LOCAL semantics, both name and value are bound parameters, never
        spliced into SQL), the query runs against the RLS-filtered view of
        every table, and the transaction ends — the GUC dies with it, so no
        pooled connection can leak one tenant's setting into another
        tenant's query.

        Fail-closed refusals, all before anything reaches the database:

        - a non-string query (``ValueError``);
        - a query the read-only guard rejects — writes and Postgres
          write-bypass functions (``ValueError``);
        - a ``tenant_guc`` that is not a dotted lowercase identifier like
          ``app.tenant_id`` (``ValueError``);
        - a ``subject`` outside db-core's strict value allow-list
          (:class:`~datalic_db_core.AccessDenied`).

        ``max_rows`` is respected the same way :meth:`execute` respects it:
        a query without its own LIMIT is wrapped with ``LIMIT max_rows + 1``
        and the response's ``truncated`` flag reports whether rows were cut.
        """
        if not isinstance(query, str):
            raise ValueError("PostgreSQL requires SQL query string")
        # Same trailing-";" strip as execute: the subquery wrap below
        # breaks on "SELECT * FROM (...;) AS _q" otherwise.
        query = query.strip()
        while query.endswith(";"):
            query = query[:-1].rstrip()
        statement = _enforce_pg_read_only(query)
        if not isinstance(tenant_guc, str) or _TENANT_GUC_RE.fullmatch(tenant_guc) is None:
            raise ValueError(
                f"tenant_guc must be a dotted lowercase identifier like "
                f"'app.tenant_id', got {tenant_guc!r} — refusing (fail closed)"
            )
        try:
            subject = validate_subject(subject)
        except ValueError as e:
            raise AccessDenied(str(e)) from e

        start = time.perf_counter()

        # Same max_rows treatment as execute: bolt LIMIT max_rows + 1 onto a
        # query that carries no LIMIT of its own, so truncation is detectable.
        q = query
        has_limit = statement.has_row_limit
        if max_rows and not has_limit:
            q = cap_rows(query, max_rows + 1, "postgres")

        try:
            async with self._pool.acquire() as conn:
                # READ ONLY: set_config is not a write, so the GUC binding
                # still works; the user's query cannot write.
                async with conn.transaction(readonly=True):
                    # is_local=true scopes the GUC to this transaction; the
                    # RLS policies' current_setting(tenant_guc) sees the
                    # subject for exactly the duration of the query below.
                    await conn.fetchval(
                        "SELECT set_config($1, $2, true)", tenant_guc, subject
                    )
                    rows = await conn.fetch(q)
        except asyncpg.exceptions.PostgresError as e:
            raise ValueError(f"Query failed: {e}")

        elapsed = int((time.perf_counter() - start) * 1000)

        truncated = max_rows and len(rows) > max_rows
        if truncated:
            rows = rows[:max_rows]

        if rows:
            columns = list(rows[0].keys())
            # NUMERIC / DECIMAL (and SUM / AVG over them) arrive as Decimal,
            # which reached callers as strings ("2698.00"); hand them back as
            # JSON numbers (text only when a float would lose digits).
            data = decimals_to_numbers([dict(r) for r in rows])
        else:
            columns = []
            data = []

        return QueryResponse(
            columns=columns, rows=data, row_count=len(data),
            execution_time_ms=elapsed, database_type=self.database_type,
            query=query, truncated=bool(truncated),
        )

    # =========================================================================
    # Metadata (required)
    # =========================================================================

    async def get_version(self) -> str:
        async with self._pool.acquire() as conn:
            return await conn.fetchval("SELECT version()")

    async def get_database_stats(self) -> DatabaseStats:
        async with self._pool.acquire() as conn:
            row = await conn.fetchrow("""
                SELECT current_database() AS db_name,
                       pg_database_size(current_database()) AS size_bytes,
                       pg_size_pretty(pg_database_size(current_database())) AS size_pretty,
                       (SELECT count(*) FROM pg_stat_activity) AS conn_count,
                       (SELECT count(*) FROM pg_tables WHERE schemaname = 'public') AS table_count,
                       version() AS ver
            """)
        return DatabaseStats(
            database_name=row["db_name"], database_type=self.database_type,
            version=row["ver"],
            total_size=row["size_pretty"], total_size_bytes=row["size_bytes"],
            table_count=row["table_count"],
            active_connections=row["conn_count"],
        )

    # =========================================================================
    # EXPLAIN
    # =========================================================================

    async def explain(
        self, query: str | dict | list, analyze: bool = False,
    ) -> ExplainResult:
        if not isinstance(query, str):
            raise ValueError("EXPLAIN requires SQL string")
        _enforce_pg_read_only(query)

        prefix = "EXPLAIN (ANALYZE, FORMAT JSON)" if analyze else "EXPLAIN (FORMAT JSON)"
        async with self._pool.acquire() as conn:
            # ANALYZE executes the query; the READ ONLY transaction keeps
            # that execution read-only at the database too.
            async with conn.transaction(readonly=True):
                rows = await conn.fetch(f"{prefix} {query}")

        plan = rows[0][0] if rows else {}
        if isinstance(plan, str):
            plan = json.loads(plan)

        node = plan[0].get("Plan", {}) if plan else {}
        warnings = []
        if node.get("Node Type") == "Seq Scan" and (node.get("Plan Rows", 0) > 10000):
            warnings.append(f"Sequential scan on large table ({node.get('Plan Rows')} rows)")

        return ExplainResult(
            plan_text=json.dumps(plan, indent=2),
            plan_json=plan,
            estimated_cost=node.get("Total Cost"),
            estimated_rows=node.get("Plan Rows"),
            actual_time_ms=node.get("Actual Total Time") if analyze else None,
            warnings=warnings or None,
        )

    # =========================================================================
    # Indexes
    # =========================================================================

    async def get_indexes(self, table: str, schema: str | None = None) -> list[IndexInfo]:
        schema = schema or self._schema
        validate_identifier(table, "table name")
        async with self._pool.acquire() as conn:
            rows = await conn.fetch("""
                SELECT i.indexname, i.indexdef,
                       pg_relation_size(c.oid) AS size_bytes,
                       pg_size_pretty(pg_relation_size(c.oid)) AS size_pretty,
                       COALESCE(s.idx_scan, 0) AS usage_count,
                       am.amname AS index_type,
                       ix.indisunique AS is_unique,
                       ix.indisprimary AS is_primary
                FROM pg_indexes i
                JOIN pg_class c ON c.relname = i.indexname
                JOIN pg_namespace n ON n.oid = c.relnamespace AND n.nspname = i.schemaname
                JOIN pg_index ix ON ix.indexrelid = c.oid
                JOIN pg_am am ON am.oid = c.relam
                LEFT JOIN pg_stat_user_indexes s ON s.indexrelid = c.oid
                WHERE i.schemaname = $1 AND i.tablename = $2
                ORDER BY usage_count DESC
            """, schema, table)

        result = []
        for r in rows:
            cols = _parse_index_columns(r["indexdef"])
            result.append(IndexInfo(
                name=r["indexname"], table=table, columns=cols,
                index_type=r["index_type"], unique=r["is_unique"], primary=r["is_primary"],
                size=r["size_pretty"], size_bytes=r["size_bytes"],
                usage_count=r["usage_count"],
            ))
        return result

    # =========================================================================
    # Constraints (SupportsConstraints) — PK / FK / unique / check
    # =========================================================================

    # Postgres encodes referential actions as single chars in pg_constraint;
    # map them to the standard SQL words the UI shows.
    _FK_ACTION = {
        "a": "NO ACTION", "r": "RESTRICT", "c": "CASCADE",
        "n": "SET NULL", "d": "SET DEFAULT",
    }
    _CONTYPE_KIND = {
        "p": CONSTRAINT_PRIMARY_KEY, "f": CONSTRAINT_FOREIGN_KEY,
        "u": CONSTRAINT_UNIQUE, "c": CONSTRAINT_CHECK,
    }

    async def get_constraints(
        self, table: str, schema: str | None = None
    ) -> list[ConstraintInfo]:
        """List PK/FK/unique/check constraints on a table (SupportsConstraints).

        Reads ``pg_constraint`` and resolves the column attnums to names in the
        catalog so the result carries real column lists, not the raw int[] keys.
        For foreign keys it also resolves the referenced table + columns and
        decodes the ON UPDATE / ON DELETE actions; for checks it returns the
        clause from ``pg_get_constraintdef``.
        """
        schema = schema or self._schema
        validate_identifier(table, "table name")
        validate_identifier(schema, "schema name")
        async with self._pool.acquire() as conn:
            rows = await conn.fetch(
                """
                SELECT con.conname AS name,
                       con.contype AS contype,
                       pg_get_constraintdef(con.oid) AS definition,
                       con.confupdtype AS upd,
                       con.confdeltype AS del,
                       confrel.relname AS ref_table,
                       (SELECT array_agg(a.attname ORDER BY k.ord)
                          FROM unnest(con.conkey) WITH ORDINALITY AS k(attnum, ord)
                          JOIN pg_attribute a
                            ON a.attrelid = con.conrelid AND a.attnum = k.attnum
                       ) AS columns,
                       (SELECT array_agg(a.attname ORDER BY k.ord)
                          FROM unnest(con.confkey) WITH ORDINALITY AS k(attnum, ord)
                          JOIN pg_attribute a
                            ON a.attrelid = con.confrelid AND a.attnum = k.attnum
                       ) AS ref_columns
                FROM pg_constraint con
                JOIN pg_class rel ON rel.oid = con.conrelid
                JOIN pg_namespace nsp ON nsp.oid = rel.relnamespace
                LEFT JOIN pg_class confrel ON confrel.oid = con.confrelid
                WHERE nsp.nspname = $1 AND rel.relname = $2
                  AND con.contype IN ('p', 'f', 'u', 'c')
                ORDER BY con.contype, con.conname
                """,
                schema, table,
            )

        result: list[ConstraintInfo] = []
        for r in rows:
            # pg_constraint's "char" columns arrive as str from PostgreSQL
            # but as bytes from CockroachDB's catalog emulation — decode so
            # the kind lookup works on both.
            contype = r["contype"]
            if isinstance(contype, (bytes, bytearray)):
                contype = contype.decode()
            kind = self._CONTYPE_KIND[contype]
            info = ConstraintInfo(
                name=r["name"], kind=kind, table=table,
                columns=list(r["columns"] or []),
            )
            if kind == CONSTRAINT_FOREIGN_KEY:
                upd, dele = r["upd"], r["del"]
                if isinstance(upd, (bytes, bytearray)):
                    upd = upd.decode()
                if isinstance(dele, (bytes, bytearray)):
                    dele = dele.decode()
                info.referenced_table = r["ref_table"]
                info.referenced_columns = list(r["ref_columns"] or [])
                info.on_update = self._FK_ACTION.get(upd)
                info.on_delete = self._FK_ACTION.get(dele)
            elif kind == CONSTRAINT_CHECK:
                # pg_get_constraintdef returns "CHECK ((expr))"; keep it whole.
                info.check_clause = r["definition"]
            result.append(info)
        return result

    # =========================================================================
    # Table stats
    # =========================================================================

    async def get_table_stats(self, table: str, schema: str | None = None) -> TableStats:
        schema = schema or self._schema
        validate_identifier(table, "table name")
        async with self._pool.acquire() as conn:
            row = await conn.fetchrow("""
                SELECT relname,
                       n_live_tup AS row_count,
                       pg_total_relation_size(relid) AS total_bytes,
                       pg_size_pretty(pg_total_relation_size(relid)) AS total_size,
                       pg_indexes_size(relid) AS index_bytes,
                       pg_size_pretty(pg_indexes_size(relid)) AS index_size,
                       n_dead_tup,
                       last_vacuum::text, last_autovacuum::text,
                       last_analyze::text, last_autoanalyze::text
                FROM pg_stat_user_tables
                WHERE schemaname = $1 AND relname = $2
            """, schema, table)

        if not row:
            return TableStats(name=table)

        return TableStats(
            name=table, row_count=row["row_count"],
            total_size=row["total_size"], total_size_bytes=row["total_bytes"],
            index_size=row["index_size"], index_size_bytes=row["index_bytes"],
            extra={
                "dead_tuples": row["n_dead_tup"],
                "last_vacuum": row["last_vacuum"],
                "last_autovacuum": row["last_autovacuum"],
                "last_analyze": row["last_analyze"],
                "last_autoanalyze": row["last_autoanalyze"],
            },
        )

    # =========================================================================
    # Column Stats (Semantic Layer)
    # =========================================================================

    async def get_column_stats(
        self, table: str, schema: str | None = None
    ) -> dict[str, ColumnStats]:
        """Get per-column statistics: cardinality, nulls, top values, range."""
        schema = schema or self._schema
        validate_identifier(table, "table name")
        validate_identifier(schema, "schema name")

        result: dict[str, ColumnStats] = {}

        async with self._pool.acquire() as conn:
            # 1. Try pg_stats first (fast — pre-computed by ANALYZE)
            pg_stats_rows = await conn.fetch(
                """
                SELECT attname, n_distinct, null_frac,
                       most_common_vals::text AS mcv,
                       most_common_freqs::text AS mcf
                FROM pg_stats
                WHERE schemaname = $1 AND tablename = $2
                """,
                schema, table,
            )
            pg_stats = {r["attname"]: r for r in pg_stats_rows}

            # 2. Get total row count
            total_rows = await self._count_rows(table, schema) or 0

            # 3. Get column list from describe_table (reuse existing)
            col_rows = await conn.fetch(
                """
                SELECT column_name, data_type, udt_name
                FROM information_schema.columns
                WHERE table_schema = $1 AND table_name = $2
                ORDER BY ordinal_position
                """,
                schema, table,
            )

            for col_row in col_rows:
                col_name = col_row["column_name"]
                col_type = col_row["data_type"]
                stats = ColumnStats(total_count=total_rows)

                if col_row["udt_name"] == "vector":
                    # pgvector embedding column: report only the row count.
                    # sampleValues / top values would put whole float
                    # arrays (often 1536 dims each) into the semantic
                    # profile and blow up the prompt, and distinct/min/max
                    # are meaningless for embeddings — skip all sampling.
                    result[col_name] = stats
                    continue

                pg = pg_stats.get(col_name)
                if pg and total_rows > 0:
                    # pg_stats available — use pre-computed values
                    stats.null_percentage = float(pg["null_frac"] or 0)
                    stats.null_count = int(stats.null_percentage * total_rows)

                    # n_distinct: >0 = exact count, <0 = fraction of rows
                    n_distinct = float(pg["n_distinct"] or 0)
                    if n_distinct > 0:
                        stats.distinct_count = int(n_distinct)
                    elif n_distinct < 0:
                        stats.distinct_count = int(abs(n_distinct) * total_rows)
                    else:
                        stats.distinct_count = 0

                    stats.is_unique = stats.distinct_count >= (total_rows - stats.null_count) * 0.99
                    stats.is_categorical = 0 < stats.distinct_count <= 50

                    # Parse most_common_vals/freqs
                    if pg["mcv"] and pg["mcf"] and stats.is_categorical:
                        stats.sample_values = _parse_pg_mcv(
                            pg["mcv"], pg["mcf"], total_rows
                        )
                else:
                    # No pg_stats — compute via query (slower, for tables not yet ANALYZEd)
                    try:
                        row = await conn.fetchrow(
                            f'SELECT COUNT(DISTINCT "{col_name}") AS dc, '
                            f'COUNT(*) FILTER (WHERE "{col_name}" IS NULL) AS nc '
                            f'FROM "{schema}"."{table}"',
                        )
                        stats.distinct_count = int(row["dc"]) if row else 0
                        stats.null_count = int(row["nc"]) if row else 0
                        stats.null_percentage = (
                            stats.null_count / total_rows if total_rows > 0 else 0
                        )
                        stats.is_unique = stats.distinct_count >= (total_rows - stats.null_count) * 0.99
                        stats.is_categorical = 0 < stats.distinct_count <= 50
                    except Exception:
                        pass

                # Get min/max/avg for numeric and date columns
                if col_type in (
                    "integer", "bigint", "smallint", "numeric", "decimal",
                    "real", "double precision", "money",
                ):
                    try:
                        agg = await conn.fetchrow(
                            f'SELECT MIN("{col_name}")::float AS mn, '
                            f'MAX("{col_name}")::float AS mx, '
                            f'AVG("{col_name}")::float AS av '
                            f'FROM "{schema}"."{table}"',
                        )
                        if agg:
                            stats.min_value = agg["mn"]
                            stats.max_value = agg["mx"]
                            stats.avg_value = agg["av"]
                    except Exception:
                        pass
                elif col_type in ("date", "timestamp without time zone", "timestamp with time zone"):
                    try:
                        agg = await conn.fetchrow(
                            f'SELECT MIN("{col_name}")::text AS mn, '
                            f'MAX("{col_name}")::text AS mx '
                            f'FROM "{schema}"."{table}"',
                        )
                        if agg:
                            stats.min_value = agg["mn"]
                            stats.max_value = agg["mx"]
                    except Exception:
                        pass

                # Get top values for categorical columns (if pg_stats didn't provide them)
                if stats.is_categorical and not stats.sample_values:
                    try:
                        top_rows = await conn.fetch(
                            f'SELECT "{col_name}"::text AS val, COUNT(*) AS cnt '
                            f'FROM "{schema}"."{table}" '
                            f'WHERE "{col_name}" IS NOT NULL '
                            f'GROUP BY "{col_name}" ORDER BY cnt DESC LIMIT 20',
                        )
                        if top_rows:
                            stats.sample_values = [
                                {
                                    "value": r["val"],
                                    "count": int(r["cnt"]),
                                    "pct": round(int(r["cnt"]) / total_rows * 100, 1) if total_rows > 0 else 0,
                                }
                                for r in top_rows
                            ]
                    except Exception:
                        pass

                result[col_name] = stats

        return result

    # =========================================================================
    # DDL
    # =========================================================================

    async def get_ddl(self, table: str, schema: str | None = None) -> str:
        validate_identifier(table, "table name")
        desc = await self.describe_table(table, schema)
        indexes = await self.get_indexes(table, schema)

        lines = [f"CREATE TABLE {table} ("]
        for col in desc.columns:
            nullable = "" if col.nullable else " NOT NULL"
            pk = " PRIMARY KEY" if col.primary_key else ""
            default = f" DEFAULT {col.default_value}" if col.default_value else ""
            lines.append(f"    {col.name} {col.native_type}{nullable}{pk}{default},")
        if lines[-1].endswith(","):
            lines[-1] = lines[-1][:-1]
        lines.append(");")

        for idx in indexes:
            if idx.primary:
                continue
            unique = "UNIQUE " if idx.unique else ""
            cols = ", ".join(idx.columns)
            lines.append(f"CREATE {unique}INDEX {idx.name} ON {table} ({cols});")

        return "\n".join(lines)

    # =========================================================================
    # Slow queries (pg_stat_statements)
    # =========================================================================

    async def get_slow_queries(self, limit: int = 10) -> list[SlowQuery]:
        async with self._pool.acquire() as conn:
            # Check if pg_stat_statements is available
            try:
                rows = await conn.fetch("""
                    SELECT query, calls,
                           mean_exec_time AS avg_ms,
                           total_exec_time AS total_ms,
                           rows
                    FROM pg_stat_statements
                    WHERE query NOT LIKE '%pg_stat_statements%'
                    ORDER BY mean_exec_time DESC
                    LIMIT $1
                """, limit)
            except asyncpg.exceptions.UndefinedTableError:
                logger.info("pg_stat_statements extension not enabled")
                return []

        return [
            SlowQuery(
                query=r["query"], avg_time_ms=r["avg_ms"],
                total_time_ms=r["total_ms"], calls=r["calls"],
                rows_returned=r["rows"],
            )
            for r in rows
        ]

    # =========================================================================
    # Running queries
    # =========================================================================

    async def get_running_queries(self) -> list[RunningQuery]:
        async with self._pool.acquire() as conn:
            rows = await conn.fetch("""
                SELECT pid::text, query, state,
                       EXTRACT(EPOCH FROM (now() - query_start)) * 1000 AS duration_ms,
                       usename, datname, wait_event_type, wait_event
                FROM pg_stat_activity
                WHERE state != 'idle' AND pid != pg_backend_pid()
                ORDER BY query_start ASC
            """)

        return [
            RunningQuery(
                pid=r["pid"], query=r["query"], state=r["state"] or "unknown",
                duration_ms=r["duration_ms"] or 0,
                user=r["usename"], database=r["datname"],
                wait_event=f"{r['wait_event_type']}: {r['wait_event']}"
                if r["wait_event"] else None,
            )
            for r in rows
        ]

    # =========================================================================
    # Locks + kill (Monitor Locks panel + Kill action)
    # =========================================================================

    async def get_locks(self) -> list[LockInfo]:
        """List locks held or awaited, joined to the owning session.

        Reads ``pg_locks`` joined to ``pg_stat_activity`` (for the owning
        session's query + wait state) and ``pg_class`` (to name the relation a
        relation-level lock targets). Our own backend is excluded so the panel
        doesn't show the query that fetched it. Ungranted (waiting) locks sort
        first so a blocked session is easy to spot.
        """
        async with self._pool.acquire() as conn:
            rows = await conn.fetch("""
                SELECT l.pid::text AS pid,
                       l.locktype AS lock_type,
                       l.mode AS mode,
                       l.granted AS granted,
                       c.relname AS relation,
                       a.datname AS database,
                       a.query AS query,
                       a.wait_event_type AS wait_event_type,
                       a.wait_event AS wait_event
                FROM pg_locks l
                LEFT JOIN pg_stat_activity a ON a.pid = l.pid
                LEFT JOIN pg_class c ON c.oid = l.relation
                WHERE l.pid IS NOT NULL AND l.pid != pg_backend_pid()
                ORDER BY l.granted ASC, l.pid
            """)

        return [
            LockInfo(
                pid=r["pid"], lock_type=r["lock_type"] or "", mode=r["mode"] or "",
                granted=bool(r["granted"]), relation=r["relation"],
                database=r["database"], query=r["query"],
                wait_event=f"{r['wait_event_type']}: {r['wait_event']}"
                if r["wait_event"] else None,
            )
            for r in rows
        ]

    async def kill_query(self, pid: str, mode: str = KILL_MODE_TERMINATE) -> bool:
        """Stop the session ``pid``; ``cancel`` aborts the statement, ``terminate`` the backend.

        Maps the cross-dialect kill modes to Postgres' own functions:
        ``cancel`` → ``pg_cancel_backend`` (signals the backend to abort its
        current query, connection survives); ``terminate`` →
        ``pg_terminate_backend`` (closes the whole backend). An unknown mode or
        a non-integer pid is a programming error this refuses rather than
        guessing. Returns Postgres' own success boolean.
        """
        if mode not in KILL_MODES:
            raise ValueError(f"unknown kill mode: {mode!r} (expected one of {KILL_MODES})")
        try:
            pid_int = int(pid)
        except (TypeError, ValueError):
            raise ValueError(f"pid must be an integer backend id, got {pid!r}")

        func = "pg_cancel_backend" if mode == KILL_MODE_CANCEL else "pg_terminate_backend"
        async with self._pool.acquire() as conn:
            result = await conn.fetchval(f"SELECT {func}($1)", pid_int)
        return bool(result)

    # =========================================================================
    # Sample
    # =========================================================================

    async def sample(self, table: str, limit: int = 5) -> QueryResponse:
        validate_identifier(table, "table name")
        return await self.execute(
            f"SELECT * FROM {quote_identifier(self._schema)}.{quote_identifier(table)} LIMIT {int(limit)}",
            max_rows=limit,
        )

    async def read_rows(
        self,
        table: str,
        limit: int,
        offset: int = 0,
        order_by: str | None = None,
        order_dir: str = "asc",
    ) -> QueryResponse:
        """Deterministic offset read (datalic_db_core.SupportsRowRead).

        sample() with OFFSET so the data-preview grid can page through the
        whole table instead of re-showing the first page. An optional
        ``ORDER BY`` (column quoted in Postgres dialect) lets the grid sort.
        """
        validate_identifier(table, "table name")
        direction = (order_dir or "asc").lower()
        if direction not in ("asc", "desc"):
            raise ValueError(
                f"unknown sort direction: {order_dir!r} (expected 'asc' or 'desc')"
            )
        order_clause = ""
        if order_by:
            validate_identifier(order_by, "order_by column")
            order_clause = f" ORDER BY {quote_identifier(order_by)} {direction.upper()}"
        return await self.execute(
            f"SELECT * FROM {quote_identifier(self._schema)}.{quote_identifier(table)}"
            f"{order_clause} LIMIT {int(limit)} OFFSET {int(offset)}",
            max_rows=limit,
        )

    async def count_rows(self, table: str, schema: str | None = None) -> int:
        """Exact row count (datalic_db_core.SupportsRowCount).

        The browse grid pairs this with read_rows to show the full total. An
        exact COUNT(*) — not the pg_class reltuples estimate _count_rows uses —
        because a paging UI's "row X of N" must be right.
        """
        sch = schema or self._schema
        validate_identifier(table, "table name")
        validate_identifier(sch, "schema name")
        async with self._pool.acquire() as conn:
            count = await conn.fetchval(
                f"SELECT COUNT(*) FROM {quote_identifier(sch)}.{quote_identifier(table)}"
            )
        return int(count)

    async def count_query(self, query: str | dict | list) -> int:
        """Exact row count of an arbitrary query result (SupportsQueryCount).

        Lets a SQL console show an exact total instead of "50+ rows". The
        count wraps the user's query as a subquery — `SELECT count(*) FROM
        (<q>) AS _c` — so an explicit LIMIT in the query is honored (the count
        reflects the rows the query actually returns). The subquery wrap and
        identifier spelling are Postgres-dialect and live here, not in the
        cross-dialect caller.
        """
        if not isinstance(query, str):
            raise ValueError("PostgreSQL requires SQL query string")
        _enforce_pg_read_only(query)
        inner = query.rstrip("; \n\t")
        async with self._pool.acquire() as conn:
            async with conn.transaction(readonly=True):
                count = await conn.fetchval(f"SELECT COUNT(*) FROM ({inner}) AS _c")
        return int(count)

    # =========================================================================
    # Vector search (pgvector — SupportsVectorSearch, present per connection)
    # =========================================================================

    async def _vector_search(
        self,
        collection: str,
        vector: list[float],
        top_k: int = 10,
        filter: dict | None = None,
    ) -> QueryResponse:
        """Similarity search over the table's pgvector column.

        Exposed as ``self.vector_search`` only on connections where the
        pgvector extension was detected (see :meth:`_on_connected`) — the
        ``isinstance(conn, SupportsVectorSearch)`` gate is False on plain
        Postgres. Composes ``ORDER BY <col> <op> $1 LIMIT k`` with the
        operator chosen from the metric of the index that exists on the
        column (never guessed); a column with no vector index falls back
        to exact L2 scan, pgvector's plain-distance default, where every
        operator is equally exact.

        Result rows carry ``id`` (the single-column primary key, or the
        row's ctid when there is none), ``score`` (the raw operator value
        — always a distance: smaller is closer, labeled via ``score_kind``
        in the response's ``native_metadata``), and the table's non-vector
        columns flattened. Raw embedding arrays are never returned.

        ``filter`` is the structured metadata-filter dict: ``{col: value}``
        equality, ``{col: None}`` IS NULL, ``{col: {"$in": [...]}}``,
        ``{col: {"$gt"|"$gte"|"$lt"|"$lte"|"$ne": value}}``. Anything else
        is refused (fail closed) rather than run unfiltered. A ``filter``
        carrying ``embed_text`` means the text→vector resolution above the
        driver did not run — a harness bug, refused with ``ValueError``.
        """
        if not self.has_pgvector:
            raise ValueError(
                "vector_search requires the pgvector extension on the "
                "connected server"
            )
        validate_identifier(collection, "table name")
        schema = self._schema
        if not isinstance(vector, list) or not vector:
            raise ValueError("vector must be a non-empty list of numbers")
        for v in vector:
            # bool is an int subclass — refuse it before the numeric check.
            if isinstance(v, bool) or not isinstance(v, (int, float)):
                raise ValueError(
                    f"vector elements must be numbers, got {type(v).__name__}"
                )
        if isinstance(top_k, bool) or not isinstance(top_k, int) or top_k < 1:
            raise ValueError(f"top_k must be a positive integer, got {top_k!r}")
        if filter and "embed_text" in filter:
            raise ValueError(
                "unresolved embed_text reached the driver — the caller must "
                "resolve text to a vector before vector_search (drivers "
                "never embed)"
            )

        start = time.perf_counter()

        async with self._pool.acquire() as conn:
            # The table's vector column. Exactly one is required for the
            # typed convenience path; with several the intent is ambiguous,
            # so refuse and point at execute() with explicit SQL.
            vec_cols = await conn.fetch(
                """
                SELECT a.attname
                FROM pg_attribute a
                JOIN pg_class c ON c.oid = a.attrelid
                JOIN pg_namespace n ON n.oid = c.relnamespace
                JOIN pg_type t ON t.oid = a.atttypid
                WHERE n.nspname = $1 AND c.relname = $2
                  AND t.typname = 'vector'
                  AND a.attnum > 0 AND NOT a.attisdropped
                ORDER BY a.attnum
                """,
                schema, collection,
            )
            if not vec_cols:
                raise ValueError(
                    f"table {schema}.{collection} has no vector column"
                )
            if len(vec_cols) > 1:
                names = ", ".join(r["attname"] for r in vec_cols)
                raise ValueError(
                    f"table {schema}.{collection} has multiple vector "
                    f"columns ({names}) — use execute() with explicit SQL"
                )
            vector_column = vec_cols[0]["attname"]

            index_rows = await conn.fetch(
                "SELECT indexdef FROM pg_indexes "
                "WHERE schemaname = $1 AND tablename = $2",
                schema, collection,
            )
            metric = self._pgvector_metric_from_indexes(
                [r["indexdef"] for r in index_rows], vector_column
            )
            operator = _PGVECTOR_METRIC_OPERATOR[metric]

            # Remaining columns become the flattened result fields; the
            # single-column primary key (when there is one) becomes "id".
            all_cols = await conn.fetch(
                """
                SELECT column_name FROM information_schema.columns
                WHERE table_schema = $1 AND table_name = $2
                ORDER BY ordinal_position
                """,
                schema, collection,
            )
            pk_rows = await conn.fetch(
                """
                SELECT a.attname FROM pg_index i
                JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = ANY(i.indkey)
                JOIN pg_class c ON c.oid = i.indrelid
                JOIN pg_namespace n ON n.oid = c.relnamespace
                WHERE i.indisprimary AND n.nspname = $1 AND c.relname = $2
                """,
                schema, collection,
            )

            pk_cols = [r["attname"] for r in pk_rows]
            if len(pk_cols) == 1:
                id_expr = f'{quote_identifier(pk_cols[0])} AS "id"'
                skip = {vector_column, pk_cols[0]}
            else:
                # No single-column primary key: the physical row id still
                # gives every row a stable-enough handle for this result.
                id_expr = 'ctid::text AS "id"'
                skip = {vector_column}

            field_exprs = [
                quote_identifier(r["column_name"])
                for r in all_cols
                if r["column_name"] not in skip
            ]

            qcol = quote_identifier(vector_column)
            select_list = ", ".join(
                [id_expr, *field_exprs, f'({qcol} {operator} $1) AS "score"']
            )

            params: list[Any] = [vector]
            where_sql = ""
            if filter:
                clauses, filter_params = self._compile_vector_filter(
                    filter, first_param_index=2
                )
                params.extend(filter_params)
                # AND-composition reuses the access-policy filter helper so
                # every WHERE this repo builds goes through one seam.
                where_sql = f" WHERE {self._row_filter_clause(tuple(clauses))}"

            sql = (
                f"SELECT {select_list} "
                f"FROM {quote_identifier(schema)}.{quote_identifier(collection)}"
                f"{where_sql} ORDER BY {qcol} {operator} $1 LIMIT {int(top_k)}"
            )

            try:
                rows = await conn.fetch(sql, *params)
            except asyncpg.exceptions.PostgresError as e:
                raise ValueError(f"vector search failed: {e}")

        elapsed = int((time.perf_counter() - start) * 1000)
        data = [dict(r) for r in rows]
        columns = list(rows[0].keys()) if rows else []

        response = QueryResponse(
            columns=columns, rows=data, row_count=len(data),
            execution_time_ms=elapsed, database_type=self.database_type,
            query=sql, truncated=False,
        )
        # db-core's QueryResponse has no typed slot for driver-native result
        # metadata yet; it is an open dataclass, so the labeling rides as an
        # attribute. All pgvector operators order ascending (smaller =
        # closer), so the score is always a distance.
        response.native_metadata = {
            "score_kind": "distance",
            "metric": metric,
            "operator": operator,
            "vector_column": vector_column,
        }
        return response

    @staticmethod
    def _pgvector_metric_from_indexes(
        indexdefs: list[str], vector_column: str
    ) -> str:
        """Read the distance metric from the column's index definition.

        pgvector encodes the metric in the index opclass
        (``vector_l2_ops`` / ``vector_cosine_ops`` / ``vector_ip_ops``) —
        querying with a different operator than the index's metric would
        silently skip the index, so the operator is read, never guessed.
        No index on the column: exact scan, default to L2 (every operator
        is exact without an index; L2 is pgvector's plain distance).
        Indexes with conflicting metrics on the same column: ambiguous —
        refuse and let the caller write explicit SQL.
        """
        metrics: set[str] = set()
        for indexdef in indexdefs:
            if vector_column not in indexdef:
                continue
            for opclass, metric in _PGVECTOR_OPCLASS_METRIC.items():
                if opclass in indexdef:
                    metrics.add(metric)
        if not metrics:
            return "l2"
        if len(metrics) > 1:
            raise ValueError(
                f"column {vector_column!r} has vector indexes with "
                f"conflicting metrics ({', '.join(sorted(metrics))}) — use "
                f"execute() with an explicit operator"
            )
        return metrics.pop()

    def _compile_vector_filter(
        self, filter: dict, first_param_index: int
    ) -> tuple[list[str], list[Any]]:
        """Compile the structured metadata-filter dict to WHERE clauses.

        Returns ``(clauses, params)`` with placeholders numbered from
        ``first_param_index``. Column names are validated + quoted with
        the repo's identifier helpers; values always travel as bound
        parameters. Any shape outside the documented vocabulary raises
        ``ValueError`` — a filter is never silently dropped or run wider
        than requested (fail closed).
        """
        if not isinstance(filter, dict):
            raise ValueError(
                f"filter must be a dict of column conditions, got "
                f"{type(filter).__name__}"
            )
        clauses: list[str] = []
        params: list[Any] = []
        index = first_param_index

        for column, condition in filter.items():
            validate_identifier(column, "filter column")
            qcol = quote_identifier(column)

            if condition is None:
                clauses.append(f"{qcol} IS NULL")
            elif isinstance(condition, dict):
                if not condition:
                    raise ValueError(
                        f"empty condition dict for filter column {column!r}"
                    )
                for op, value in condition.items():
                    if op == "$in":
                        if not isinstance(value, list) or not value:
                            raise ValueError(
                                f"$in for {column!r} requires a non-empty list"
                            )
                        clauses.append(f"{qcol} = ANY(${index})")
                        params.append(value)
                        index += 1
                    elif op in _VECTOR_FILTER_COMPARATORS:
                        clauses.append(
                            f"{qcol} {_VECTOR_FILTER_COMPARATORS[op]} ${index}"
                        )
                        params.append(value)
                        index += 1
                    else:
                        raise ValueError(
                            f"unknown filter operator for {column!r}: {op!r} "
                            f"(expected $in or one of "
                            f"{sorted(_VECTOR_FILTER_COMPARATORS)})"
                        )
            elif isinstance(condition, (str, int, float, bool)):
                clauses.append(f"{qcol} = ${index}")
                params.append(condition)
                index += 1
            else:
                raise ValueError(
                    f"unsupported filter value for {column!r}: "
                    f"{type(condition).__name__}"
                )

        return clauses, params

    # =========================================================================
    # BaseSQLColumnStatsMixin plumbing (for analyze_column)
    # =========================================================================
    #
    # The mixin's `analyze_column` method produces the rich single-column
    # envelope the agent's tool expects.
    # It calls into `_execute_stats_query`, `_get_columns`, `_quote`, and
    # `_stddev_expression` — Postgres uses the mixin defaults for all of
    # them except `_execute_stats_query`, which we implement here by
    # borrowing the connector's own pool.
    #
    # Note: the mixin's `get_column_stats` is NOT used by Postgres — the
    # existing custom `get_column_stats` above (which reads pg_stats for
    # pre-computed values) is strictly better for this dialect, so the
    # subclass method wins via MRO. The mixin's `analyze_column` provides
    # only the new single-column rich envelope, which
    # has no pre-existing Postgres-specific override.

    def _guard_stats_predicate(self, probe_sql: str) -> None:
        """Check a caller's ``where_clause`` with this engine's own list of refused functions."""
        _enforce_pg_read_only(probe_sql)

    async def _execute_stats_query(
        self, query: str, params: list | None = None
    ) -> list[dict[str, Any]]:
        """Run a stats query via the connection pool; return list[dict].

        The mixin's `analyze_column` builds parameter-less queries (table
        + column identifiers are already quoted via `_quote`), so `params`
        is usually None. Preserved for forward compatibility if a dialect
        override wants to use placeholders.
        """
        if self._pool is None:
            await self.connect()
        async with self._pool.acquire() as conn:
            if params:
                rows = await conn.fetch(query, *params)
            else:
                rows = await conn.fetch(query)
        return [dict(r) for r in rows]

    # ------------------------------------------------------------------
    # Chart-axis classification. Postgres
    # follows the SQL default verbatim — `id` / `*_id` are FKs/PKs to
    # strip from chart input, numeric columns are metrics, everything
    # else is an x-axis candidate. Exposed as a method (rather than
    # left for the host to fall back on the default helper) so future
    # PG-specific overrides — e.g. hiding `tableoid` / `xmin` /
    # `ctid` system columns from charts — are a single-file change
    # that doesn't ripple into its callers.
    # ------------------------------------------------------------------

    def classify_result_columns(
        self,
        columns: list[Any],
        rows: list[list[Any]],
    ) -> list[ColumnRole]:
        """Delegate to the SQL-family default."""
        return classify_result_columns_sql(columns, rows)


# =========================================================================
# Postgres-family flavors (thin subclasses, one repo — many connector keys)
# =========================================================================

class TimescaleDBConnector(PostgreSQLConnector):
    """TimescaleDB — plain Postgres plus the ``timescaledb`` extension.

    Connecting to a server without the extension is a hard connect error
    (never a silent plain-Postgres session): the user picked the
    TimescaleDB connector because they expect hypertables and
    ``time_bucket()`` to exist. ``describe_table`` marks hypertables so
    downstream consumers can tell them apart from ordinary tables.
    """

    database_type = "timescaledb"

    def __init__(self, config: dict[str, Any]) -> None:
        super().__init__(config)
        self._timescaledb_version: str | None = None

    async def _on_connected(self) -> None:
        await super()._on_connected()
        async with self._pool.acquire() as conn:
            version = await conn.fetchval(
                "SELECT extversion FROM pg_extension WHERE extname = 'timescaledb'"
            )
        if version is None:
            raise ConnectionError(
                "This server does not have the timescaledb extension "
                "installed. Install it (CREATE EXTENSION timescaledb) and "
                "reconnect, or connect with the plain 'postgresql' "
                "connector instead."
            )
        self._timescaledb_version = str(version)

    async def describe_table(self, table: str, schema: str | None = None) -> SchemaResponse:
        response = await super().describe_table(table, schema)
        sch = schema or self._schema
        async with self._pool.acquire() as conn:
            is_hypertable = await conn.fetchval(
                "SELECT 1 FROM timescaledb_information.hypertables "
                "WHERE hypertable_schema = $1 AND hypertable_name = $2",
                sch, table,
            )
        if is_hypertable:
            response.table_type = "HYPERTABLE"
        return response


class CockroachDBConnector(PostgreSQLConnector):
    """CockroachDB — Postgres wire protocol, its own catalog reality.

    Postgres catalog features CockroachDB lacks are gated, not left to
    break at runtime: the capability flag is off in
    ``COCKROACHDB_CAPABILITIES`` *and* the inherited method is marked
    unimplemented by assigning ``None`` at class level — the standard way
    to opt a subclass out of a ``runtime_checkable`` Protocol member, so
    ``isinstance(conn, Supports…)`` gates report False and no caller ever
    reaches a query the server cannot answer.

    - No ``pg_stat_statements`` → no slow-query listing.
    - ``pg_locks`` exists only as an always-empty compatibility stub →
      no lock listing.
    - ``pg_stat_activity`` / ``pg_cancel_backend`` are stubs → running
      queries come from ``crdb_internal.cluster_queries`` and kill uses
      CockroachDB's own ``CANCEL QUERY`` / ``CANCEL SESSION``.
    - ``EXPLAIN (FORMAT JSON)`` is unsupported → text ``EXPLAIN``.
    """

    database_type = "cockroachdb"

    # CockroachDB has no pg_stat_statements; statement history lives in
    # crdb_internal.statement_statistics with different semantics and
    # retention. Capability off + method unimplemented, never a broken
    # runtime query. ``None`` is how a class marks a runtime_checkable
    # Protocol member as not provided — isinstance(conn,
    # SupportsSlowQueries) is False for this flavor.
    get_slow_queries = None  # type: ignore[assignment]

    # pg_locks on CockroachDB is a compatibility stub that always returns
    # zero rows; real lock introspection (crdb_internal.cluster_locks) has
    # a different shape. Capability off + method unimplemented, same
    # pattern as above — isinstance(conn, SupportsLocks) is False.
    get_locks = None  # type: ignore[assignment]

    # Ids in crdb_internal.cluster_queries: hex query ids and
    # numeric-looking session ids. Validated before ever being spliced
    # into a CANCEL statement (CANCEL QUERY/SESSION does not accept a
    # bound placeholder in every CockroachDB version, so the id is
    # validated to this strict shape and inlined as a quoted literal).
    _CRDB_ID_RE = re.compile(r"[0-9a-f]{8,64}\Z")

    async def get_running_queries(self) -> list[RunningQuery]:
        """List running statements from ``crdb_internal.cluster_queries``.

        The base implementation reads ``pg_stat_activity``, which
        CockroachDB only stubs; ``cluster_queries`` is the real source and
        its ``query_id`` is exactly what ``CANCEL QUERY`` needs, so the
        returned ``pid`` feeds :meth:`kill_query` directly.
        """
        async with self._pool.acquire() as conn:
            rows = await conn.fetch(
                """
                SELECT query_id, session_id, query, phase, user_name,
                       application_name,
                       EXTRACT(EPOCH FROM (now() - start)) * 1000 AS duration_ms
                FROM crdb_internal.cluster_queries
                WHERE query NOT LIKE '%crdb_internal.cluster_queries%'
                ORDER BY start ASC
                """
            )

        return [
            RunningQuery(
                pid=r["query_id"], query=r["query"],
                state=(r["phase"] or "unknown").lower(),
                duration_ms=float(r["duration_ms"] or 0),
                user=r["user_name"], database=r["application_name"],
            )
            for r in rows
        ]

    async def kill_query(self, pid: str, mode: str = KILL_MODE_TERMINATE) -> bool:
        """Stop a statement (``cancel``) or its whole session (``terminate``).

        CockroachDB's ``pg_cancel_backend`` / ``pg_terminate_backend`` are
        stubs, so the cross-dialect kill modes map to the native statements:
        ``cancel`` → ``CANCEL QUERY <id>``; ``terminate`` → look up the
        query's session in ``crdb_internal.cluster_queries`` and ``CANCEL
        SESSION``. ``pid`` is the ``query_id`` returned by
        :meth:`get_running_queries`. Unknown mode or malformed id: refuse
        (fail closed). A query id that is no longer running returns False.
        """
        if mode not in KILL_MODES:
            raise ValueError(f"unknown kill mode: {mode!r} (expected one of {KILL_MODES})")
        if not isinstance(pid, str) or self._CRDB_ID_RE.fullmatch(pid) is None:
            raise ValueError(
                f"pid must be a CockroachDB query id (lowercase hex), got {pid!r}"
            )

        async with self._pool.acquire() as conn:
            if mode == KILL_MODE_CANCEL:
                statement = f"CANCEL QUERY '{pid}'"
            else:
                session_id = await conn.fetchval(
                    "SELECT session_id FROM crdb_internal.cluster_queries "
                    "WHERE query_id = $1",
                    pid,
                )
                if session_id is None:
                    return False
                if self._CRDB_ID_RE.fullmatch(str(session_id)) is None:
                    raise ValueError(
                        f"unexpected session id shape from server: {session_id!r}"
                    )
                statement = f"CANCEL SESSION '{session_id}'"
            try:
                await conn.execute(statement)
            except asyncpg.exceptions.PostgresError as e:
                logger.warning(
                    "[cockroachdb] kill_query failed for %s (%s): %s",
                    pid, mode, e, exc_info=True,
                )
                return False
        return True

    async def explain(
        self, query: str | dict | list, analyze: bool = False,
    ) -> ExplainResult:
        """Text ``EXPLAIN`` — CockroachDB has no ``FORMAT JSON`` option."""
        if not isinstance(query, str):
            raise ValueError("EXPLAIN requires SQL string")
        _enforce_pg_read_only(query)

        prefix = "EXPLAIN ANALYZE" if analyze else "EXPLAIN"
        async with self._pool.acquire() as conn:
            async with conn.transaction(readonly=True):
                rows = await conn.fetch(f"{prefix} {query}")

        plan_text = "\n".join(str(r[0]) for r in rows)
        return ExplainResult(plan_text=plan_text)

    # pg_stat_user_tables / pg_total_relation_size are missing on
    # CockroachDB, so the inherited table-stats query would error at
    # runtime. Capability off + method unimplemented (Protocol opt-out).
    get_table_stats = None  # type: ignore[assignment]

    async def get_database_stats(self) -> DatabaseStats:
        """Database overview from surfaces CockroachDB actually has.

        The inherited query calls ``pg_database_size`` /
        ``pg_stat_activity``, which CockroachDB does not implement; table
        counts come from ``information_schema`` and session counts from
        ``crdb_internal.cluster_sessions`` instead. Size totals are not
        cheaply available, so they stay None.
        """
        async with self._pool.acquire() as conn:
            row = await conn.fetchrow(
                """
                SELECT current_database() AS db_name,
                       version() AS ver,
                       (SELECT count(*) FROM information_schema.tables
                        WHERE table_schema = 'public'
                          AND table_type = 'BASE TABLE') AS table_count,
                       (SELECT count(*) FROM crdb_internal.cluster_sessions)
                           AS conn_count
                """
            )
        return DatabaseStats(
            database_name=row["db_name"], database_type=self.database_type,
            version=row["ver"],
            table_count=int(row["table_count"]),
            active_connections=int(row["conn_count"]),
        )

    async def get_indexes(self, table: str, schema: str | None = None) -> list[IndexInfo]:
        """Index listing without the Postgres size/usage catalog calls.

        Same catalog join as the base implementation minus
        ``pg_relation_size`` and ``pg_stat_user_indexes`` — CockroachDB
        implements neither, so the inherited query errors. Size and usage
        stay None.
        """
        schema = schema or self._schema
        validate_identifier(table, "table name")
        async with self._pool.acquire() as conn:
            rows = await conn.fetch(
                """
                SELECT i.indexname, i.indexdef,
                       am.amname AS index_type,
                       ix.indisunique AS is_unique,
                       ix.indisprimary AS is_primary
                FROM pg_indexes i
                JOIN pg_class c ON c.relname = i.indexname
                JOIN pg_namespace n ON n.oid = c.relnamespace AND n.nspname = i.schemaname
                JOIN pg_index ix ON ix.indexrelid = c.oid
                JOIN pg_am am ON am.oid = c.relam
                WHERE i.schemaname = $1 AND i.tablename = $2
                ORDER BY i.indexname
                """,
                schema, table,
            )

        return [
            IndexInfo(
                name=r["indexname"], table=table,
                columns=_parse_index_columns(r["indexdef"]),
                index_type=r["index_type"], unique=r["is_unique"],
                primary=r["is_primary"],
            )
            for r in rows
        ]


class SupabaseConnector(PostgreSQLConnector):
    """Supabase — hosted Postgres with direct and pooled endpoints.

    Direct connections (typically port 5432) behave exactly like plain
    Postgres. Pooled connections go through Supabase's pgbouncer-style
    pooler (typically port 6543) in transaction mode, where server-side
    prepared statements break — so the pooler preset disables asyncpg's
    statement cache. Both URL shapes are accepted; the preset is chosen
    from the host/port, with an explicit ``pooler`` config override.
    """

    database_type = "supabase"

    POOLER_PORT = 6543

    def _pool_kwargs(self) -> dict[str, Any]:
        kwargs = super()._pool_kwargs()
        if self._is_pooler_endpoint():
            # pgbouncer transaction mode multiplexes many clients over few
            # server sessions; a prepared statement cached on one server
            # session is invisible on the next, so asyncpg must not cache.
            kwargs["statement_cache_size"] = 0
        return kwargs

    def _is_pooler_endpoint(self) -> bool:
        """True when the configured endpoint is the Supabase pooler.

        Explicit ``pooler: true/false`` in the config always wins; else
        the pooler is recognized by its conventional port (6543) or its
        hostname (``*.pooler.supabase.com``).
        """
        if "pooler" in self.config:
            return bool(self.config["pooler"])
        host = str(self.config.get("host", ""))
        try:
            port = int(self.config.get("port", 5432))
        except (TypeError, ValueError):
            port = 5432
        return port == self.POOLER_PORT or ".pooler.supabase." in host


class NeonConnector(PostgreSQLConnector):
    """Neon — serverless Postgres with autosuspending computes.

    Two connection presets on top of plain Postgres:

    - A longer default connect timeout: the first connection after
      autosuspend waits for the compute's cold start, which can exceed
      an aggressive client-side timeout.
    - Optional ``endpoint`` config key: Neon routes by SNI, and clients
      that cannot send SNI must pass the endpoint id as a startup option
      (``options=endpoint%3D<id>`` in the DSN). When the id is derivable
      from the hostname and SNI works (asyncpg's default TLS stack does),
      the option is unnecessary — it is only added when configured.
    """

    database_type = "neon"

    # Neon cold starts after autosuspend routinely take several seconds;
    # give connect more headroom than a pooled always-on server needs.
    DEFAULT_CONNECT_TIMEOUT = 120.0

    # Endpoint ids look like ``ep-cool-name-123456`` — letters, digits,
    # hyphens. Validated before being spliced into the DSN query string.
    _ENDPOINT_ID_RE = re.compile(r"[A-Za-z0-9-]+\Z")

    def _pool_kwargs(self) -> dict[str, Any]:
        kwargs = super()._pool_kwargs()
        kwargs["timeout"] = self.config.get(
            "connect_timeout", self.DEFAULT_CONNECT_TIMEOUT
        )
        endpoint = self.config.get("endpoint")
        if endpoint:
            if not isinstance(endpoint, str) or self._ENDPOINT_ID_RE.fullmatch(endpoint) is None:
                raise ValueError(
                    f"Neon endpoint id must be letters/digits/hyphens, got {endpoint!r}"
                )
            # %3D is an URL-encoded '=': the startup option itself is
            # ``endpoint=<id>`` and must survive DSN query parsing.
            separator = "&" if "?" in kwargs["dsn"] else "?"
            kwargs["dsn"] = f"{kwargs['dsn']}{separator}options=endpoint%3D{endpoint}"
        return kwargs


# -------------------------------------------------------------------------
# Engine version labels — the server string is parsed, never assumed
# -------------------------------------------------------------------------
#
# Postgres-wire engines all answer ``version()`` with a Postgres-looking
# string. Each flavor below looks for its own marker in what the server
# says; when the marker is absent (a flavor key pointed at a different
# server) the raw string is returned unchanged and a warning is logged,
# so a version display never claims an engine the server did not name.

# "PostgreSQL 11.2-YB-2024.2.2.1-b0 on x86_64-pc-linux-gnu, ..."
_YUGABYTE_VERSION_RE = re.compile(r"PostgreSQL ([\d.]+)-YB-([\d.]+)")
# "PostgreSQL 9.4.26 (Greenplum Database 6.25.3 build commit:...)"
_GREENPLUM_VERSION_RE = re.compile(r"PostgreSQL ([\d.]+) \(Greenplum Database ([\d.]+)")
# Leading "PostgreSQL <x.y>" of any version() string.
_PG_VERSION_RE = re.compile(r"PostgreSQL ([\d.]+)")


def label_yugabytedb_version(raw: str) -> str | None:
    """``"YugabyteDB <yb> (PostgreSQL <pg>)"`` from a YSQL ``version()``, else None."""
    m = _YUGABYTE_VERSION_RE.search(raw or "")
    if not m:
        return None
    return f"YugabyteDB {m.group(2).rstrip('.')} (PostgreSQL {m.group(1).rstrip('.')})"


def label_greenplum_version(raw: str) -> str | None:
    """``"Greenplum <gp> (PostgreSQL <pg>)"`` from a Greenplum ``version()``, else None."""
    m = _GREENPLUM_VERSION_RE.search(raw or "")
    if not m:
        return None
    return f"Greenplum {m.group(2).rstrip('.')} (PostgreSQL {m.group(1).rstrip('.')})"


def _pg_base_version(raw: str) -> str:
    """The ``x.y`` after ``PostgreSQL`` in a ``version()`` string, or ``"unknown"``."""
    m = _PG_VERSION_RE.search(raw or "")
    return m.group(1).rstrip(".") if m else "unknown"


class YugabyteDBConnector(PostgreSQLConnector):
    """YugabyteDB (YSQL) — the Postgres query layer over a distributed store.

    YSQL reuses the Postgres query layer, so SQL, ``information_schema``,
    ``pg_catalog``, ``EXPLAIN (FORMAT JSON)``, ``READ ONLY`` transactions
    and the pgvector extension all behave as on Postgres. What differs:

    - The default YSQL port is 5433, not 5432.
    - ``version()`` names YugabyteDB behind a ``-YB-`` marker; the version
      label reads it from there.
    - Table storage lives in DocDB, not in Postgres heap files, so
      ``pg_total_relation_size`` / ``pg_indexes_size`` do not describe the
      real footprint. Table stats keep the row/vacuum fields and leave the
      sizes empty rather than report misleading numbers.
    """

    database_type = "yugabytedb"

    DEFAULT_PORT = 5433

    def __init__(self, config: dict[str, Any]) -> None:
        """Plain-Postgres config with YSQL's default port when none is given."""
        if "port" not in config:
            config = {**config, "port": self.DEFAULT_PORT}
        super().__init__(config)

    async def get_version(self) -> str:
        """``"YugabyteDB <yb> (PostgreSQL <pg>)"``; raw ``version()`` if unrecognised."""
        raw = await super().get_version()
        label = label_yugabytedb_version(raw)
        if label is None:
            logger.warning("[yugabytedb] server did not identify as YugabyteDB: %r", raw)
            return raw
        return label

    async def get_table_stats(self, table: str, schema: str | None = None) -> TableStats:
        """Row count and maintenance timestamps from ``pg_stat_user_tables``.

        Sizes are omitted: YSQL tables are stored in DocDB tablets, which the
        Postgres relation-size functions do not measure.
        """
        schema = schema or self._schema
        validate_identifier(table, "table name")
        async with self._pool.acquire() as conn:
            row = await conn.fetchrow("""
                SELECT n_live_tup AS row_count, n_dead_tup,
                       last_vacuum::text, last_autovacuum::text,
                       last_analyze::text, last_autoanalyze::text
                FROM pg_stat_user_tables
                WHERE schemaname = $1 AND relname = $2
            """, schema, table)
        if not row:
            return TableStats(name=table)
        return TableStats(
            name=table, row_count=row["row_count"],
            extra={
                "dead_tuples": row["n_dead_tup"],
                "last_vacuum": row["last_vacuum"],
                "last_autovacuum": row["last_autovacuum"],
                "last_analyze": row["last_analyze"],
                "last_autoanalyze": row["last_autoanalyze"],
            },
        )


class GreenplumConnector(PostgreSQLConnector):
    """Greenplum — massively parallel Postgres (6.x on PG 9.4, 7.x on PG 12).

    Gated against the Postgres 9.4 catalog Greenplum 6 still ships:

    - No slow-query listing: ``pg_stat_statements`` is not part of
      Greenplum, and the column names the base query uses
      (``mean_exec_time``) only exist from Postgres 13. Capability off and
      method unimplemented, the CockroachDB pattern.
    - Running queries and locks read ``pg_stat_activity`` without
      ``wait_event_type`` / ``wait_event`` (Postgres 9.6+ columns that
      Greenplum 6 lacks). The rest of the session row is the same.
    - Greenplum's own catalog schemas (``gp_toolkit``, append-optimised
      segment and bitmap-index schemas) are hidden from the scope picker.
    - :meth:`get_distribution_key` reports the table's distribution policy
      from ``gp_distribution_policy`` (columns, or random / replicated).
    """

    database_type = "greenplum"

    _SCOPE_SYSTEM_SCHEMAS = PostgreSQLConnector._SCOPE_SYSTEM_SCHEMAS + (
        "gp_toolkit", "pg_aoseg", "pg_bitmapindex",
    )

    # pg_stat_statements does not exist on Greenplum. Capability off +
    # method unimplemented (runtime_checkable Protocol opt-out).
    get_slow_queries = None  # type: ignore[assignment]

    async def get_version(self) -> str:
        """``"Greenplum <gp> (PostgreSQL <pg>)"``; raw ``version()`` if unrecognised."""
        raw = await super().get_version()
        label = label_greenplum_version(raw)
        if label is None:
            logger.warning("[greenplum] server did not identify as Greenplum: %r", raw)
            return raw
        return label

    async def get_running_queries(self) -> list[RunningQuery]:
        """Active sessions from ``pg_stat_activity`` without 9.6+ wait columns."""
        async with self._pool.acquire() as conn:
            rows = await conn.fetch("""
                SELECT pid::text, query, state,
                       EXTRACT(EPOCH FROM (now() - query_start)) * 1000 AS duration_ms,
                       usename, datname
                FROM pg_stat_activity
                WHERE state != 'idle' AND pid != pg_backend_pid()
                ORDER BY query_start ASC
            """)
        return [
            RunningQuery(
                pid=r["pid"], query=r["query"], state=r["state"] or "unknown",
                duration_ms=r["duration_ms"] or 0,
                user=r["usename"], database=r["datname"],
            )
            for r in rows
        ]

    async def get_locks(self) -> list[LockInfo]:
        """Locks from ``pg_locks`` joined to the owning session, no wait columns."""
        async with self._pool.acquire() as conn:
            rows = await conn.fetch("""
                SELECT l.pid::text AS pid, l.locktype AS lock_type, l.mode AS mode,
                       l.granted AS granted, c.relname AS relation,
                       a.datname AS database, a.query AS query
                FROM pg_locks l
                LEFT JOIN pg_stat_activity a ON a.pid = l.pid
                LEFT JOIN pg_class c ON c.oid = l.relation
                WHERE l.pid IS NOT NULL AND l.pid != pg_backend_pid()
                ORDER BY l.granted ASC, l.pid
            """)
        return [
            LockInfo(
                pid=r["pid"], lock_type=r["lock_type"] or "", mode=r["mode"] or "",
                granted=bool(r["granted"]), relation=r["relation"],
                database=r["database"], query=r["query"],
            )
            for r in rows
        ]

    async def get_distribution_key(
        self, table: str, schema: str | None = None,
    ) -> dict[str, Any]:
        """How a table's rows are spread over segments.

        Returns ``{"policy": "hash", "columns": [...]}`` for a hash-distributed
        table, ``{"policy": "random", "columns": []}`` for random distribution,
        ``{"policy": "replicated", "columns": []}`` for a replicated table
        (Greenplum 7), and ``{"policy": "none", "columns": []}`` when the
        relation has no distribution entry (a view, or a master-only table).
        """
        schema = schema or self._schema
        validate_identifier(table, "table name")
        validate_identifier(schema, "schema name")
        async with self._pool.acquire() as conn:
            policy = await conn.fetchrow(
                """
                SELECT p.*
                FROM gp_distribution_policy p
                JOIN pg_class c ON c.oid = p.localoid
                JOIN pg_namespace n ON n.oid = c.relnamespace
                WHERE n.nspname = $1 AND c.relname = $2
                """,
                schema, table,
            )
            if policy is None:
                return {"policy": "none", "columns": []}
            # Greenplum 6 stores the key as attrnums; 7 as distkey (int2vector).
            keys = dict(policy)
            attnums = keys.get("distkey") if "distkey" in keys else keys.get("attrnums")
            if keys.get("policytype") == "r":
                return {"policy": "replicated", "columns": []}
            attnums = [int(a) for a in (attnums or [])]
            if not attnums:
                return {"policy": "random", "columns": []}
            names = await conn.fetch(
                """
                SELECT a.attnum, a.attname FROM pg_attribute a
                WHERE a.attrelid = $1 AND a.attnum = ANY($2::int2[])
                """,
                keys["localoid"], attnums,
            )
        by_num = {int(r["attnum"]): r["attname"] for r in names}
        return {"policy": "hash", "columns": [by_num[a] for a in attnums if a in by_num]}


class AlloyDBConnector(PostgreSQLConnector):
    """AlloyDB for PostgreSQL — Google's managed Postgres-compatible engine.

    Catalog-compatible with Postgres (pgvector ships with it, detected per
    connection like on Postgres), so the only delta is identity:
    ``version()`` reads as stock Postgres, and AlloyDB is recognised by its
    own ``alloydb.*`` / ``google_columnar_engine.*`` server settings.
    """

    database_type = "alloydb"

    _ALLOYDB_SETTING_QUERY = (
        "SELECT 1 FROM pg_settings "
        "WHERE name LIKE 'alloydb.%' OR name LIKE 'google_columnar_engine.%' LIMIT 1"
    )

    async def get_version(self) -> str:
        """``"AlloyDB (PostgreSQL <pg>)"``; raw ``version()`` if not AlloyDB."""
        raw = await super().get_version()
        async with self._pool.acquire() as conn:
            marker = await conn.fetchval(self._ALLOYDB_SETTING_QUERY)
        if marker is None:
            logger.warning("[alloydb] server did not identify as AlloyDB: %r", raw)
            return raw
        return f"AlloyDB (PostgreSQL {_pg_base_version(raw)})"


class AuroraPostgresConnector(PostgreSQLConnector):
    """Amazon Aurora PostgreSQL-Compatible Edition.

    Catalog-compatible with Postgres; ``aurora_version()`` names the Aurora
    release, which the version label leads with. Superuser-only server
    functions are unavailable to the ``rds_superuser`` role, but none of them
    sit on the read path.
    """

    database_type = "aurora-postgres"

    async def get_version(self) -> str:
        """``"Aurora PostgreSQL <aurora> (PostgreSQL <pg>)"``; raw if not Aurora."""
        raw = await super().get_version()
        async with self._pool.acquire() as conn:
            try:
                aurora = await conn.fetchval("SELECT aurora_version()")
            except asyncpg.exceptions.UndefinedFunctionError as e:
                logger.warning(
                    "[aurora-postgres] server has no aurora_version(), so it is "
                    "not Aurora; reporting its own version string %r: %s",
                    raw, e, exc_info=True,
                )
                return raw
        return f"Aurora PostgreSQL {aurora} (PostgreSQL {_pg_base_version(raw)})"


# =========================================================================
# Helpers
# =========================================================================

def _parse_index_columns(indexdef: str) -> list[str]:
    """Extract column names from CREATE INDEX definition."""
    match = re.search(r'\((.+)\)', indexdef)
    if match:
        return [c.strip().strip('"') for c in match.group(1).split(",")]
    return []


def _parse_pg_mcv(mcv_str: str, mcf_str: str, total_rows: int) -> list[dict[str, Any]]:
    """Parse pg_stats most_common_vals and most_common_freqs arrays."""
    try:
        # pg_stats returns arrays as {val1,val2,...} strings
        vals_clean = mcv_str.strip("{}")
        freqs_clean = mcf_str.strip("{}")

        if not vals_clean or not freqs_clean:
            return []

        vals = [v.strip().strip('"') for v in vals_clean.split(",")]
        freqs = [float(f.strip()) for f in freqs_clean.split(",")]

        result = []
        for v, f in zip(vals, freqs):
            result.append({
                "value": v,
                "count": int(f * total_rows),
                "pct": round(f * 100, 1),
            })
        return result[:20]
    except Exception:
        return []
