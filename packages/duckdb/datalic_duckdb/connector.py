"""DuckDBConnector — wraps the DuckDB Python driver with the shared
datalic-db-core response models.

Config:
    {
        "path": "/path/to/local.duckdb",   # required (":memory:" allowed)
        "schema": "user_data",             # default schema for list_tables/describe
        "read_only": false,                # open read-only if True
    }

Concurrency: DuckDB allows multiple in-process connections to the same
file with shared buffers, so a connector opened here coexists with any
other in-process connection to the same path.
"""

from __future__ import annotations

import asyncio
import logging
import time
from typing import Any

import duckdb

from datalic_db_core import (
    ColumnInfo,
    DatabaseStats,
    QueryResponse,
    SchemaResponse,
    classify_result_columns_sql,
    normalize_type,
)
from datalic_db_core import BaseSQLColumnStatsMixin, BaseSQLCohortMixin
from datalic_db_core.security import quote_identifier, validate_identifier
from datalic_duckdb.read_guard import raise_if_not_read_only

# datalic_db_core.read_only is imported lazily inside enforce_read_only (the only place it is
# used) so a consumer that ONLY introspects — connect / list_tables /
# describe_table / get_column_stats — doesn't drag in its dependency
# tree. The write/exec guard still enforces on execution.

from datalic_duckdb.access_policy import DuckDBAccessPolicyMixin
from datalic_duckdb.text_search import DuckDBTextSearchMixin
from datalic_duckdb.vector_search import DuckDBVectorSearchMixin
from datalic_duckdb.objects import (
    DuckDBObjectDDLMixin,
    DuckDBObjectListMixin,
    DuckDBObjectSearchMixin,
)
from datalic_duckdb.prep import DuckDBPrepMixin
from datalic_duckdb.prep_native import DuckDBPrepNativeMixin
from datalic_duckdb.rowwrite import DuckdbRowWriteMixin
from datalic_duckdb.writeback import DuckDBWriteMixin


logger = logging.getLogger(__name__)


class DuckDBConnector(
    DuckDBAccessPolicyMixin,
    DuckDBWriteMixin,
    DuckdbRowWriteMixin,
    DuckDBPrepMixin,
    DuckDBPrepNativeMixin,
    BaseSQLColumnStatsMixin,
    BaseSQLCohortMixin,
    DuckDBObjectListMixin,
    DuckDBObjectDDLMixin,
    DuckDBObjectSearchMixin,
    DuckDBTextSearchMixin,
    DuckDBVectorSearchMixin,
):
    """DuckDB connector. Implements the shared Connector contract plus
    the three per-DB mixins (`ReadMixin`, `PrepMixin`, `WriteBackMixin`).

    With the mixins present, uploaded DuckDB sources go through the native
    **in-database** path — no fetch-out / re-materialize round-trip.
    """

    database_type = "duckdb"

    def __init__(self, config: dict[str, Any]) -> None:
        self.config = config or {}
        self._path = self.config.get("path") or ":memory:"
        self._schema = self.config.get("schema") or "main"
        self._read_only = bool(self.config.get("read_only", False))
        # Folders / ``scheme://bucket/prefix`` URLs a read-only connection may
        # read files from (read_csv, read_parquet, FROM '<path>' …). Empty:
        # no file or URL is readable through a read-only connection.
        roots = self.config.get("file_roots") or ()
        if isinstance(roots, str):
            roots = (roots,)
        self._file_roots: tuple[str, ...] = tuple(roots)
        if self._file_roots:
            from datalic_duckdb.scoped.path_scope import PathScope

            PathScope.from_roots(self._file_roots)  # fail fast on a bad root
        self._conn: duckdb.DuckDBPyConnection | None = None
        # Guard connect/disconnect transitions and serialise master-
        # connection-only ops. Per-query work runs on a cursor and
        # does NOT take this lock — see ``_run_on_cursor``.
        self._conn_lock = asyncio.Lock()

    # --- Connection lifecycle ---

    async def connect(self) -> None:
        if self._conn is not None:
            return
        async with self._conn_lock:
            if self._conn is not None:  # double-checked under lock
                return
            self._conn = await asyncio.to_thread(
                duckdb.connect, self._path, self._read_only,
            )
            # Make unqualified table refs resolve through the
            # configured schema. LLM-generated SQL sometimes uses
            # ``FROM customers`` instead of ``FROM user_data.customers``;
            # search_path makes both work, matching how
            # PostgreSQL/MySQL connectors behave.
            if self._schema and self._schema != "main":
                try:
                    await asyncio.to_thread(
                        self._conn.execute,
                        f"SET search_path = '{self._schema},main'",
                    )
                except Exception as e:
                    logger.warning(
                        "[DuckDBConnector.connect] could not set "
                        "search_path to %r: %s",
                        self._schema, e,
                    )

    async def disconnect(self) -> None:
        async with self._conn_lock:
            if self._conn is not None:
                self._conn.close()
                self._conn = None

    async def test_connection(self) -> bool:
        try:
            await self.connect()
            await self._run_on_cursor(lambda cur: cur.execute("SELECT 1"))
            return True
        except Exception:
            return False

    # --- Cursor helper (production-critical, see top-of-file note) ---
    #
    # DuckDB's ``DuckDBPyConnection`` is NOT safe for concurrent use
    # from multiple threads. ``asyncio.to_thread`` runs each call on
    # whatever thread is free in the default ThreadPoolExecutor, so
    # two parallel coroutines hitting ``self._conn.execute(...)`` can
    # corrupt internal state and segfault the whole Python process —
    # observed in production 2026-05-07 (SIGSEGV at 0x2f, near-null
    # deref in `_duckdb.cpython-313-darwin.so`).
    #
    # The fix is the documented DuckDB-Python pattern: each query
    # uses its own cursor (`self._conn.cursor()`), which is a
    # lightweight handle sharing the underlying database. Cursors
    # are isolated and may run in parallel.
    #
    # Every per-query path on this connector funnels through
    # ``_run_on_cursor`` so there's exactly one place that owns the
    # cursor → execute → fetch → close lifecycle. Direct access to
    # ``self._conn.execute`` is reserved for the connect/disconnect
    # critical section above.
    async def _run_on_cursor(self, fn):
        """Run ``fn(cursor)`` on a fresh DuckDB cursor in a worker thread.

        ``fn`` may return any value (a list, tuple, scalar, …) — it
        is forwarded verbatim. The cursor is closed after ``fn``
        returns even if ``fn`` raises.
        """
        if self._conn is None:
            await self.connect()

        def _runner() -> Any:
            assert self._conn is not None  # for type checker
            cur = self._conn.cursor()
            try:
                # search_path is connection-local in DuckDB, and a cursor
                # is an independent connection that does NOT inherit the
                # search_path set on self._conn in connect(). Every query
                # runs on a fresh cursor, so the schema must be re-applied
                # here or unqualified table refs (FROM customers) fail to
                # resolve even though connect() set the path.
                if self._schema and self._schema != "main":
                    try:
                        cur.execute(f"SET search_path = '{self._schema},main'")
                    except Exception as e:
                        logger.warning(
                            "[DuckDBConnector._run_on_cursor] could not set "
                            "search_path to %r on cursor; unqualified table "
                            "refs may not resolve: %s",
                            self._schema, e,
                        )
                return fn(cur)
            finally:
                try:
                    cur.close()
                except Exception:  # pragma: no cover — defensive
                    pass

        return await asyncio.to_thread(_runner)

    # --- Query ---

    async def execute_query(self, *args, **kwargs):
        """Legacy alias for :meth:`execute`, the db-core standard method name.

        Some callers use the older ``execute_query`` name; keep both so
        neither path breaks. Delegates verbatim — same args, same result.
        """
        return await self.execute(*args, **kwargs)

    async def execute(
        self,
        query: str | dict,
        max_rows: int = 1000,
        timeout_seconds: int | None = None,
        order_by: str | None = None,
        order_dir: str = "asc",
        offset: int = 0,
    ) -> QueryResponse:
        if not isinstance(query, str):
            raise ValueError("DuckDB requires SQL query string")
        if self._read_only:
            # The file is also opened with duckdb.connect(read_only=True), so
            # DuckDB refuses writes to it; the guard additionally refuses
            # what read_only mode still allows (COPY ... TO a file, INSTALL /
            # LOAD, ATTACH of another, writable database).
            self.enforce_read_only(query)
        await self.connect()

        direction = (order_dir or "asc").lower()
        if direction not in ("asc", "desc"):
            raise ValueError(
                f"unknown sort direction: {order_dir!r} (expected 'asc' or 'desc')"
            )

        # Grid-driven sort/paging: subquery-wrap so a trailing ORDER BY / LIMIT /
        # OFFSET attaches cleanly. DuckDB is Postgres-compatible — ANSI
        # double-quote quoting + `LIMIT n OFFSET m` — and that dialect detail
        # stays here. The default no-sort/no-offset path is unchanged.
        run_query = query
        if order_by or offset:
            clauses = ""
            if order_by:
                validate_identifier(order_by, "order_by column")
                clauses += f" ORDER BY {quote_identifier(order_by)} {direction.upper()}"
            if max_rows:
                clauses += f" LIMIT {int(max_rows) + 1}"
            if offset:
                clauses += f" OFFSET {int(offset)}"
            run_query = f"SELECT * FROM ({query}){clauses}"

        start = time.perf_counter()

        def _run(cur):
            cur.execute(run_query)
            cols = [d[0] for d in cur.description] if cur.description else []
            # Fetch one row past the cap (to flag truncation), never the whole
            # result: on MotherDuck a bare SELECT * over a large table would
            # otherwise stream every row to the client just to show max_rows.
            if max_rows:
                return cols, cur.fetchmany(int(max_rows) + 1)
            return cols, cur.fetchall()

        cols, rows = await self._run_on_cursor(_run)
        elapsed = int((time.perf_counter() - start) * 1000)

        truncated = bool(max_rows) and len(rows) > max_rows
        if truncated:
            rows = rows[:max_rows]

        data = [dict(zip(cols, r)) for r in rows]
        return QueryResponse(
            columns=cols,
            rows=data,
            row_count=len(data),
            execution_time_ms=elapsed,
            database_type=self.database_type,
            query=query,
            truncated=truncated,
        )

    # --- Schema ---

    async def list_tables(
        self, schema: str | None = None,
    ) -> list[dict[str, str]]:
        """Return tables with their schema-qualified canonical form.

        DuckDB connections may target a non-default schema (the
        upload-pipeline puts user data in ``user_data`` rather than
        ``main``). Returning just the bare name forced callers to
        guess what DuckDB's ``Did you mean "<schema>.<name>"?`` hint
        was suggesting — surfacing the qualified form directly stops
        that loop at the source.

        Return-item shape:
            {"name": "<bare>", "schema": "<schema>",
             "fully_qualified": '"<schema>"."<bare>"'}

        Quoting matches the SQL family default — ANSI double-quote
        on identifiers — which DuckDB accepts in every SELECT,
        JOIN, COPY, and DDL clause. The string is ready to drop
        verbatim into an ``exec_duckdb`` call.

        Consumers that only need bare names extract ``item["name"]``
        — the agent's tool body, cross-DB tool, and the MCP server's
        wire-contract boundary all do this at the point of use.
        """
        s = schema or self._schema

        def _run(cur):
            cur.execute(
                "SELECT table_name FROM information_schema.tables "
                "WHERE table_schema = ? ORDER BY table_name",
                [s],
            )
            return [r[0] for r in cur.fetchall()]

        names = await self._run_on_cursor(_run)
        return [
            {
                "name": n,
                "schema": s,
                "fully_qualified": f'"{s}"."{n}"',
            }
            for n in names
        ]

    async def describe_table(
        self, table: str, schema: str | None = None,
    ) -> SchemaResponse:
        s = schema or self._schema

        def _run(cur):
            cur.execute(
                "SELECT column_name, data_type, is_nullable "
                "FROM information_schema.columns "
                "WHERE table_schema = ? AND table_name = ? "
                "ORDER BY ordinal_position",
                [s, table],
            )
            col_rows = cur.fetchall()

            row_count: int | None = None
            try:
                rc = cur.execute(
                    f'SELECT COUNT(*) FROM "{s}"."{table}"'
                ).fetchone()
                row_count = int(rc[0]) if rc else None
            except Exception as e:
                logger.warning(
                    "[DuckDBConnector.describe_table] row_count failed for %s.%s: %s",
                    s, table, e,
                )
            return col_rows, row_count

        col_rows, row_count = await self._run_on_cursor(_run)
        columns = [
            ColumnInfo(
                name=r[0],
                data_type=normalize_type(r[1] or ""),
                native_type=r[1] or "",
                nullable=(r[2] == "YES"),
                primary_key=False,
            )
            for r in col_rows
        ]
        return SchemaResponse(
            name=table,
            database_type=self.database_type,
            columns=columns,
            row_count=row_count,
        )

    async def sample(self, table: str, limit: int = 5) -> QueryResponse:
        s = self._schema
        return await self.execute(
            f'SELECT * FROM "{s}"."{table}" LIMIT {int(limit)}',
            max_rows=limit,
        )

    async def read_rows(
        self, table: str, limit: int, offset: int = 0,
        order_by: str | None = None, order_dir: str = "asc",
    ) -> QueryResponse:
        """Deterministic offset read (datalic_db_core.SupportsRowRead).

        Pages the data-preview grid past the first page; an optional ORDER BY
        (column quoted in DuckDB's ANSI double-quote dialect) lets it sort.
        """
        validate_identifier(table, "table name")
        order = ""
        if order_by:
            validate_identifier(order_by, "order_by column")
            direction = (order_dir or "asc").lower()
            if direction not in ("asc", "desc"):
                raise ValueError(
                    f"unknown sort direction: {order_dir!r} (expected 'asc' or 'desc')"
                )
            order = f" ORDER BY {quote_identifier(order_by)} {direction.upper()}"
        return await self.execute(
            f'SELECT * FROM {quote_identifier(self._schema)}.{quote_identifier(table)}'
            f'{order} LIMIT {int(limit)} OFFSET {int(offset)}',
            max_rows=limit,
        )

    async def count_rows(self, table: str, schema: str | None = None) -> int:
        """Exact row count (datalic_db_core.SupportsRowCount)."""
        validate_identifier(table, "table name")
        s = schema or self._schema

        def _run(cur):
            cur.execute(f"SELECT COUNT(*) FROM {quote_identifier(s)}.{quote_identifier(table)}")
            row = cur.fetchone()
            return int(row[0]) if row else 0

        return await self._run_on_cursor(_run)

    async def count_query(self, query: str | dict | list) -> int:
        """Exact row count for an arbitrary query (datalic_db_core.SupportsQueryCount).

        Wraps the user query as a subquery so an explicit LIMIT in the
        original SQL is honored — the count reflects exactly the rows
        the query would return, not the underlying table size.

        DuckDB uses ANSI double-quote identifier quoting and the
        ``SELECT COUNT(*) FROM (<inner>) AS _c`` subquery alias form,
        matching DuckDB's SQL dialect. Dialect detail lives here.

        Raises:
            ValueError: when ``query`` is not a SQL string (DuckDB has
                no non-SQL query representation).
            ReadOnlyViolationError: when the query is destructive (gate
                applied via ``self.enforce_read_only``).
        """
        if not isinstance(query, str):
            raise ValueError("DuckDB requires SQL query string")
        self.enforce_read_only(query)
        inner = query.rstrip("; \n\t")

        def _run(cur):
            cur.execute(f"SELECT COUNT(*) FROM ({inner}) AS _c")
            row = cur.fetchone()
            return int(row[0]) if row else 0

        return await self._run_on_cursor(_run)

    async def get_version(self) -> str:
        r = await self._run_on_cursor(
            lambda cur: cur.execute("SELECT version()").fetchone()
        )
        return f"DuckDB {r[0]}" if r else "DuckDB"

    async def get_database_stats(self) -> DatabaseStats:
        tables = await self.list_tables()
        version = await self.get_version()
        return DatabaseStats(
            database_name=self._path,
            database_type=self.database_type,
            version=version,
            table_count=len(tables),
        )

    # ------------------------------------------------------------------
    # BaseSQLColumnStatsMixin plumbing (for analyze_column)
    # ------------------------------------------------------------------
    #
    # DuckDB is largely Postgres-compatible — mixin defaults work for
    # `_quote` (double-quote), `_stddev_expression` (STDDEV), and
    # `_avg_expression` (AVG(CAST(col AS DOUBLE))). Default schema is
    # 'main' (configurable via config["schema"]); the mixin reads
    # self._schema. Only `_execute_stats_query` needs a concrete impl.

    async def _execute_stats_query(
        self, query: str, params: list | None = None
    ) -> list[dict[str, Any]]:
        """Execute a stats query via DuckDB's in-process connection.

        Routed through ``_run_on_cursor`` so each call gets its own
        cursor — DuckDB's master connection is not safe for
        concurrent use from multiple threads, and ``analyze_column``
        deliberately fans out across columns. Parameter binding uses
        '?' placeholders (standard DuckDB).
        """
        def _run(cur) -> list[dict[str, Any]]:
            if params:
                cur.execute(query, params)
            else:
                cur.execute(query)
            cols = [d[0] for d in cur.description] if cur.description else []
            rows = cur.fetchall()
            return [dict(zip(cols, r)) for r in rows]

        return await self._run_on_cursor(_run)

    # ------------------------------------------------------------------
    # Chart-axis classification. SQL family follows the
    # default verbatim; the method is exposed here so future
    # dialect-specific tweaks (system columns, synthetic scores, etc.)
    # are a single-file change that doesn't ripple into its callers.
    # ------------------------------------------------------------------

    def classify_result_columns(
        self,
        columns: list,
        rows: list,
    ):
        """Delegate to the SQL-family default."""
        return classify_result_columns_sql(columns, rows)

    # ------------------------------------------------------------------
    # Connection access control: DuckDB-specific destructive surface.
    #
    # IMPORTANT: DuckDB powers Datalic's file-upload path.
    # File connections default to access_mode=read_write because the
    # workspace-scoped DuckDB file IS the user's working data. The gate
    # below still applies when a DuckDB connection is explicitly set to
    # read_only or when DuckDB is used as a remote-source attach
    # (e.g., DuckDB attached to Postgres via the duckdb-postgres extension).
    # ------------------------------------------------------------------

    def enforce_read_only(self, query: str) -> None:
        """Block destructive SQL on read-only DuckDB connections.

        Layers, in order:
          1. ``is_destructive_sql()`` from ``datalic_db_core.read_only`` — ANSI-family
             keyword regex.
          2. ``COPY`` writeback to disk (e.g., ``COPY t TO 'file.parquet'``)
             — DuckDB's primary write-to-disk path beyond standard DML.
          3. State-mutating ``PRAGMA`` writes (best-effort: ``PRAGMA
             enable_external_access``, ``PRAGMA threads=`` etc.).
          4. Extension management — ``INSTALL`` and ``LOAD`` extensions
             (loads arbitrary native code; always blocked when
             read_only).

        ``ATTACH`` is logged but **not** blocked — it's a routing
        configuration. Subsequent writes through the attached DB are
        caught by this same gate when they fire.

        Raises:
            ReadOnlyViolationError: when the query mutates state.
        """
        # Structural guard first: one parsed read statement, no write
        # or side-effecting function anywhere in the tree.
        raise_if_not_read_only(query, file_roots=getattr(self, "_file_roots", ()))
        from datalic_db_core.read_only import (
            READ_ONLY_ERROR_MSG,
            ReadOnlyViolationError,
            is_destructive_sql,
        )

        if is_destructive_sql(query, dialect="duckdb"):
            raise ReadOnlyViolationError(READ_ONLY_ERROR_MSG)

        if _DUCK_COPY_TO_REGEX.search(query):
            raise ReadOnlyViolationError(READ_ONLY_ERROR_MSG)

        if _DUCK_PRAGMA_WRITE_REGEX.search(query):
            raise ReadOnlyViolationError(READ_ONLY_ERROR_MSG)

        if _DUCK_EXTENSION_REGEX.search(query):
            raise ReadOnlyViolationError(READ_ONLY_ERROR_MSG)

        if _DUCK_ATTACH_REGEX.search(query):
            logger.warning(
                "DuckDB ATTACH detected — routing surface to a "
                "remote/foreign source. Subsequent writes through the "
                "attached DB are still gated by this check."
            )

    async def introspect_scope(self) -> dict:
        """Introspect databases + leaf objects.

        Returns the IntrospectedObject taxonomy for
        the connection wizard.

        DuckDB's ``SHOW DATABASES`` returns the in-memory/file DB plus
        any ``ATTACH``ed databases. The cross-dialect "database" maps
        to a DuckDB database, "schema" maps to DuckDB's
        ``information_schema.schemata`` rows.

        Tables, views, and sequences come from
        ``information_schema.tables`` and ``information_schema.sequences``
        (filtered to non-system schemas).

        Attached databases are tagged ``is_federation_route=True`` —
        they may route to remote Postgres/MySQL/SQLite via DuckDB
        extensions.
        """
        # All work runs on per-call cursors — see ``_run_on_cursor``
        # for why DuckDB's master connection isn't safe to share.
        db_names = await self._run_on_cursor(
            lambda cur: [
                r[0] for r in cur.execute(
                    "SELECT database_name FROM duckdb_databases() "
                    "WHERE NOT internal"
                ).fetchall()
            ]
        )

        databases: list[dict[str, Any]] = []
        objects: list[dict[str, Any]] = []

        for db_name in db_names:
            # Schemas in this DB.
            schema_names = await self._run_on_cursor(
                lambda cur, _db=db_name: [
                    r[0] for r in cur.execute(
                        "SELECT schema_name FROM information_schema.schemata "
                        "WHERE catalog_name = ? AND schema_name NOT IN "
                        "('information_schema', 'pg_catalog')",
                        [_db],
                    ).fetchall()
                ]
            )

            # Tables, views per schema.
            table_count = 0
            for schema_name in schema_names:
                rows = await self._run_on_cursor(
                    lambda cur, _db=db_name, _sn=schema_name: cur.execute(
                        "SELECT table_name, table_type FROM "
                        "information_schema.tables "
                        "WHERE table_catalog = ? AND table_schema = ?",
                        [_db, _sn],
                    ).fetchall()
                )
                for name, ttype in rows:
                    # ttype is BASE TABLE / VIEW / LOCAL TEMPORARY / etc.
                    if ttype == "BASE TABLE":
                        obj_type = "table"
                        is_writable = True
                    elif ttype == "VIEW":
                        obj_type = "view"
                        is_writable = False
                    else:
                        # Skip TEMPORARY / SYSTEM TABLE etc.
                        continue
                    table_count += 1 if obj_type == "table" else 0
                    objects.append({
                        "database": db_name,
                        "schema": schema_name,
                        "name": name,
                        "object_type": obj_type,
                        "is_writable_target": is_writable,
                        # Attached databases are federation routes.
                        "is_federation_route": db_name != "memory" and db_name != "main",
                    })

            databases.append({
                "name": db_name,
                "schema_count": len(schema_names),
                "table_count": table_count,
            })

        return {"databases": databases, "objects": objects}


# ── Dialect-specific destructive-surface regexes ──────────────
import re as _re  # noqa: E402

_DUCK_COPY_TO_REGEX = _re.compile(
    # COPY <thing> TO '<path>'  — write to disk
    r"(?:^|;)\s*COPY\s+.+?\s+TO\s+",
    _re.IGNORECASE | _re.MULTILINE | _re.DOTALL,
)
_DUCK_PRAGMA_WRITE_REGEX = _re.compile(
    r"(?:^|;)\s*PRAGMA\s+\w+\s*(?:=|\()",
    _re.IGNORECASE | _re.MULTILINE,
)
_DUCK_EXTENSION_REGEX = _re.compile(
    # INSTALL <ext>  or  LOAD <ext>
    r"(?:^|;)\s*(?:INSTALL|LOAD)\s+\w+",
    _re.IGNORECASE | _re.MULTILINE,
)
_DUCK_ATTACH_REGEX = _re.compile(
    r"(?:^|;)\s*ATTACH\s+",
    _re.IGNORECASE | _re.MULTILINE,
)
