"""
Redshift connector — wraps asyncpg (PG wire-compatible) with datalic-db-core interface.


"""

from __future__ import annotations

import logging
import time
from typing import Any
from urllib.parse import quote_plus

import asyncpg

from datalic_db_core.row_cap import cap_rows
from datalic_db_core import (
    ColumnInfo,
    DatabaseStats,
    ExplainResult,
    QueryResponse,
    SchemaResponse,
    TableStats,
    classify_result_columns_sql,
    normalize_type,
)
from datalic_db_core import AccessDenied, validate_subject
from datalic_db_core.security import validate_identifier, quote_identifier
from datalic_redshift.read_guard import enforce_redshift_read_only, raise_if_not_read_only

from datalic_db_core.read_only import (
    READ_ONLY_ERROR_MSG,
    ReadOnlyViolationError,
    is_destructive_sql,
)
from datalic_db_core import BaseSQLColumnStatsMixin, BaseSQLCohortMixin

from datalic_redshift.writeback import RedshiftWriteMixin

from datalic_redshift.access_policy import RedshiftAccessPolicyMixin
from datalic_redshift.rowwrite import RedshiftRowWriteMixin
from datalic_redshift.prep import RedshiftPrepMixin
from datalic_redshift.prep_native import RedshiftPrepNativeMixin
from datalic_redshift.objects import (
    RedshiftObjectDDLMixin,
    RedshiftObjectListMixin,
    RedshiftObjectSearchMixin,
)


logger = logging.getLogger(__name__)


class RedshiftConnector(
    BaseSQLColumnStatsMixin,
    BaseSQLCohortMixin,
    RedshiftObjectListMixin,
    RedshiftObjectDDLMixin,
    RedshiftObjectSearchMixin,
    RedshiftWriteMixin,
    RedshiftRowWriteMixin,
    RedshiftPrepMixin,
    RedshiftPrepNativeMixin,
    RedshiftAccessPolicyMixin,
):
    """Amazon Redshift connector (PostgreSQL wire-compatible via asyncpg)."""

    database_type = "redshift"
    DEFAULT_TIMEOUT = 300.0  # Redshift is slower

    def __init__(self, config: dict[str, Any]) -> None:
        self.config = config
        self._pool: asyncpg.Pool | None = None
        self._schema = config.get("schema", "public")

    async def connect(self) -> None:
        if self._pool is not None:
            return
        host = self.config.get("host", "localhost")
        port = self.config.get("port", 5439)
        database = self.config.get("database", "dev")
        user = self.config.get("user") or self.config.get("username", "awsuser")
        password = (self.config.get("password") or "").strip()

        dsn = f"postgresql://{quote_plus(user)}:{quote_plus(password)}@{host}:{port}/{database}"
        ssl = self.config.get("sslmode", "require")
        ssl_ctx = None if ssl == "disable" else ssl

        self._pool = await asyncpg.create_pool(
            dsn=dsn, min_size=2, max_size=10,
            command_timeout=self.DEFAULT_TIMEOUT, ssl=ssl_ctx,
        )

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

    async def list_tables(
        self, schema: str | None = None,
    ) -> list[dict[str, str]]:
        """Return tables with their schema-qualified canonical form.

        Redshift is Postgres-wire-compatible; ANSI double-quote
        ``"schema"."table"`` round-trips through every SELECT, JOIN,
        and DDL clause. Surfacing the qualified form directly means
        the agent pastes it verbatim into an ``exec_redshift`` call
        instead of guessing at quoting or schema prefixes.

        Return-item shape:
            {"name": "<bare>", "schema": "<schema>",
             "fully_qualified": '"<schema>"."<bare>"'}

        Consumers that only need bare names extract ``item["name"]``
        at the point of use.
        """
        schema = schema or self._schema
        async with self._pool.acquire() as conn:
            rows = await conn.fetch(
                "SELECT tablename FROM pg_tables WHERE schemaname = $1 "
                "UNION SELECT viewname FROM pg_views WHERE schemaname = $1 "
                "ORDER BY 1", schema,
            )
            names = [r[0] for r in rows]
        return [
            {
                "name": n,
                "schema": schema,
                "fully_qualified": f'"{schema}"."{n}"',
            }
            for n in names
        ]

    async def describe_table(self, table: str, schema: str | None = None) -> SchemaResponse:
        schema = schema or self._schema
        validate_identifier(table, "table name")
        validate_identifier(schema, "schema name")
        async with self._pool.acquire() as conn:
            rows = await conn.fetch(
                "SELECT column_name, data_type, is_nullable, column_default "
                "FROM information_schema.columns "
                "WHERE table_schema = $1 AND table_name = $2 "
                "ORDER BY ordinal_position", schema, table,
            )
            count_row = await conn.fetchrow(
                "SELECT reltuples::bigint FROM pg_class c "
                "JOIN pg_namespace n ON n.oid = c.relnamespace "
                "WHERE n.nspname = $1 AND c.relname = $2", schema, table,
            )

        columns = [
            ColumnInfo(
                name=r["column_name"],
                data_type=normalize_type(r["data_type"]),
                native_type=r["data_type"],
                nullable=r["is_nullable"] == "YES",
                default_value=r["column_default"],
            )
            for r in rows
        ]
        return SchemaResponse(
            name=table, database_type="redshift", columns=columns,
            row_count=int(count_row[0]) if count_row and count_row[0] > 0 else None,
        )

    async def execute_query(self, *args, **kwargs):
        """Legacy alias for :meth:`execute`, the db-core standard method name.

        Some callers use the older ``execute_query`` name; keep both so
        neither path breaks. Delegates verbatim — same args, same result.
        """
        return await self.execute(*args, **kwargs)

    async def execute(
        self, query: str | dict | list, max_rows: int = 1000, timeout_seconds: int | None = None,
        order_by: str | None = None, order_dir: str = "asc", offset: int = 0,
    ) -> QueryResponse:
        if not isinstance(query, str):
            raise ValueError("Redshift requires SQL query string")
        enforce_redshift_read_only(query)

        direction = (order_dir or "asc").lower()
        if direction not in ("asc", "desc"):
            raise ValueError(
                f"unknown sort direction: {order_dir!r} (expected 'asc' or 'desc')"
            )

        start = time.perf_counter()
        q = query
        if order_by or offset:
            # Grid-driven sort/paging. Wrap the query in a subquery and bolt on
            # ORDER BY / LIMIT / OFFSET. Identifier quoting (ANSI double-quote)
            # and the LIMIT n OFFSET m spelling are Redshift dialect (Postgres-
            # derived) and live here, not in the cross-dialect query router
            #. The no-sort/no-offset branch below is
            # left byte-for-byte unchanged so the default passthrough is intact.
            clauses = ""
            if order_by:
                validate_identifier(order_by, "order_by column")
                clauses += f" ORDER BY {quote_identifier(order_by)} {direction.upper()}"
            if max_rows:
                clauses += f" LIMIT {int(max_rows) + 1}"
            if offset:
                clauses += f" OFFSET {int(offset)}"
            q = f"SELECT * FROM ({query}){clauses}"
        elif max_rows and "LIMIT" not in query.upper():
            q = cap_rows(query, max_rows + 1, "redshift")

        async with self._pool.acquire() as conn:
            timeout = timeout_seconds or self.DEFAULT_TIMEOUT
            await conn.execute(f"SET statement_timeout = '{int(timeout * 1000)}'")
            try:
                rows = await conn.fetch(q)
            finally:
                await conn.execute("RESET statement_timeout")

        elapsed = int((time.perf_counter() - start) * 1000)
        truncated = max_rows and len(rows) > max_rows
        if truncated:
            rows = rows[:max_rows]

        columns = list(rows[0].keys()) if rows else []
        data = [dict(r) for r in rows]
        return QueryResponse(
            columns=columns, rows=data, row_count=len(data),
            execution_time_ms=elapsed, database_type="redshift",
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
        binds the tenant session variable (``set_config`` with
        ``is_local=true`` — SET LOCAL semantics, both name and value are
        bound parameters, never spliced into SQL), the query runs against
        the RLS-filtered view of every table, and the transaction ends —
        the setting dies with it, so no pooled connection can leak one
        tenant's context into another tenant's query. Redshift's RLS
        policies read the value back with ``current_setting``.

        Fail-closed refusals, all before anything reaches the database:

        - a non-string query (``ValueError``);
        - a query the Redshift read-only guard rejects — ANSI writes plus
          Redshift-specific surfaces like COPY, UNLOAD, CALL
          (``ReadOnlyViolationError``);
        - a ``tenant_guc`` that is not a dotted lowercase identifier like
          ``app.tenant_id`` (``ValueError``);
        - a ``subject`` outside db-core's strict value allow-list
          (:class:`~datalic_db_core.AccessDenied`).

        ``max_rows`` is respected the same way :meth:`execute` respects it:
        a query without its own LIMIT is wrapped with ``LIMIT max_rows + 1``
        and the response's ``truncated`` flag reports whether rows were cut.
        """
        if not isinstance(query, str):
            raise ValueError("Redshift requires SQL query string")
        # The full Redshift guard (ANSI destructive keywords + COPY/UNLOAD/
        # CALL/etc.), not just db-core's cross-dialect keyword check — the
        # RLS path must block every write surface the plain read path blocks.
        self.enforce_read_only(query)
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
        q_upper = query.upper().strip()
        has_limit = "LIMIT" in q_upper
        if max_rows and not has_limit:
            q = cap_rows(query, max_rows + 1, "redshift")

        try:
            async with self._pool.acquire() as conn:
                async with conn.transaction():
                    # is_local=true scopes the setting to this transaction;
                    # the RLS policies' current_setting(tenant_guc) sees the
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
            data = [dict(r) for r in rows]
        else:
            columns = []
            data = []

        return QueryResponse(
            columns=columns, rows=data, row_count=len(data),
            execution_time_ms=elapsed, database_type="redshift",
            query=query, truncated=bool(truncated),
        )

    async def get_version(self) -> str:
        async with self._pool.acquire() as conn:
            return await conn.fetchval("SELECT version()")

    async def get_database_stats(self) -> DatabaseStats:
        version = await self.get_version()
        tables = await self.list_tables()
        return DatabaseStats(
            database_name=self.config.get("database", "dev"),
            database_type="redshift", version=version,
            table_count=len(tables),
        )

    async def explain(self, query: str | dict | list, analyze: bool = False) -> ExplainResult:
        if not isinstance(query, str):
            raise ValueError("EXPLAIN requires SQL string")
        enforce_redshift_read_only(query)
        prefix = "EXPLAIN" if not analyze else "EXPLAIN ANALYZE"
        async with self._pool.acquire() as conn:
            rows = await conn.fetch(f"{prefix} {query}")
        text = "\n".join(r[0] for r in rows) if rows else ""
        return ExplainResult(plan_text=text)

    async def get_table_stats(self, table: str, schema: str | None = None) -> TableStats:
        schema = schema or self._schema
        validate_identifier(table, "table name")
        async with self._pool.acquire() as conn:
            row = await conn.fetchrow(
                "SELECT \"table\", size, tbl_rows FROM svv_table_info "
                "WHERE \"schema\" = $1 AND \"table\" = $2", schema, table,
            )
        if not row:
            return TableStats(name=table)
        size_bytes = (row["size"] or 0) * 1024 * 1024  # MB to bytes
        return TableStats(
            name=table, row_count=row["tbl_rows"],
            total_size=_fmt(size_bytes), total_size_bytes=size_bytes,
        )

    async def sample(self, table: str, limit: int = 5) -> QueryResponse:
        validate_identifier(table, "table name")
        return await self.execute(
            f"SELECT * FROM {quote_identifier(self._schema)}.{quote_identifier(table)} LIMIT {int(limit)}", max_rows=limit,
        )

    async def read_rows(
        self, table: str, limit: int, offset: int = 0,
        order_by: str | None = None, order_dir: str = "asc",
    ) -> QueryResponse:
        """Deterministic offset read (datalic_db_core.SupportsRowRead).

        sample() with OFFSET so the data-preview grid can page through the
        whole table instead of re-showing the first page. An optional
        ``ORDER BY`` (column quoted in Redshift dialect) lets the grid sort.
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
        exact COUNT(*) — not the svv_table_info tbl_rows estimate get_table_stats
        uses — because a paging UI's "row X of N" must be right.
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
        """Exact row count of an arbitrary query result (datalic_db_core.SupportsQueryCount).

        Lets the Console result footer show an exact total instead of "50+ rows".
        The count wraps the user's query as a subquery — SELECT COUNT(*) FROM
        (<q>) AS _c — so an explicit LIMIT in the query is honored: the returned
        count reflects the rows the query actually produces, not the underlying
        table size.

        The subquery alias ``_c`` and the ANSI double-quote identifier spelling
        are Redshift dialect (Postgres-derived) and live here, not in the
        cross-dialect caller.
        """
        if not isinstance(query, str):
            raise ValueError("Redshift requires SQL query string")
        self.enforce_read_only(query)
        inner = query.rstrip("; \n\t")
        async with self._pool.acquire() as conn:
            count = await conn.fetchval(f"SELECT COUNT(*) FROM ({inner}) AS _c")
        return int(count)

    # --- Column Stats (Semantic Layer) ---

    async def _execute_stats_query(self, query: str, params: list | None = None) -> list[dict[str, Any]]:
        async with self._pool.acquire() as conn:
            rows = await conn.fetch(query)
            return [dict(r) for r in rows]

    def _avg_expression(self, col: str) -> str:
        return f"AVG(CAST({col} AS FLOAT))"

    # ------------------------------------------------------------------
    # Chart-axis classification. SQL family follows the
    # default verbatim; the method is exposed here so future
    # dialect-specific tweaks (system columns, synthetic scores, etc.)
    # are a single-file change that doesn't ripple into AskService.
    # ------------------------------------------------------------------

    def classify_result_columns(
        self,
        columns: list,
        rows: list,
    ):
        """Delegate to the SQL-family default."""
        return classify_result_columns_sql(columns, rows)

    def enforce_read_only(self, query: str) -> None:
        """ANSI + Redshift-specific (COPY, UNLOAD, VACUUM, ANALYZE,
        REFRESH MATERIALIZED VIEW, CALL stored procs, external schemas)."""
        # Structural guard first: one parsed read statement, no write
        # or side-effecting function anywhere in the tree.
        raise_if_not_read_only(query)
        if is_destructive_sql(query, dialect="redshift"):
            raise ReadOnlyViolationError(READ_ONLY_ERROR_MSG)
        if _RS_DESTRUCTIVE_REGEX.search(query):
            raise ReadOnlyViolationError(READ_ONLY_ERROR_MSG)

    async def introspect_scope(self) -> dict:
        """RS-2: returns Redshift DBs (filters system DBs)."""
        await self.connect()
        databases: list[dict[str, Any]] = []
        try:
            async with self._pool.acquire() as conn:
                rows = await conn.fetch(
                    "SELECT datname FROM pg_database WHERE datistemplate = false "
                    "AND datname NOT IN ('padb_harvest','dev','awsdatasharing')"
                )
                for r in rows:
                    databases.append({
                        "name": r["datname"],
                        "schema_count": 0,
                        "table_count": 0,
                    })
        except Exception as e:
            logger.warning("introspect_scope failed: %s", e, exc_info=True)
        return {"databases": databases, "objects": []}


import re as _re  # noqa: E402

_RS_DESTRUCTIVE_REGEX = _re.compile(
    r"(?:^|;)\s*(?:"
    r"COPY\s+|UNLOAD\s+|"
    r"VACUUM\s*|ANALYZE\s*|"
    r"REFRESH\s+MATERIALIZED\s+VIEW|"
    r"CALL\s+|"
    r"GRANT\s+|REVOKE\s+|"
    r"CREATE\s+(?:USER|GROUP)|DROP\s+(?:USER|GROUP)|"
    r"CREATE\s+EXTERNAL\s+(?:TABLE|SCHEMA)"
    r")",
    _re.IGNORECASE | _re.MULTILINE,
)


# Strict shape for the tenant session-variable name execute_rls sets: a
# dotted two-part identifier like ``app.tenant_id`` (custom session context
# names must be dotted; an undotted name could collide with a built-in
# server setting). The name is validated, never quoted-and-trusted —
# anything outside this shape is refused (fail closed). It is still only
# ever sent to the server as a bound parameter of set_config, never
# spliced into SQL.
_TENANT_GUC_RE = _re.compile(r"[a-z_][a-z0-9_]*\.[a-z_][a-z0-9_]*\Z")


def _fmt(n: int) -> str:
    for u in ("B", "KB", "MB", "GB", "TB"):
        if n < 1024:
            return f"{n:.1f} {u}" if n != int(n) else f"{n} {u}"
        n /= 1024
    return f"{n:.1f} PB"
