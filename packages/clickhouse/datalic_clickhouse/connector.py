"""
ClickHouse connector — wraps clickhouse-driver with datalic-db-core interface.


Enhanced with: ClickHouse/mcp-clickhouse, Altinity/altinity-mcp
"""

from __future__ import annotations

import asyncio
import logging
import threading
import time
from typing import Any

from datalic_db_core import (
    ColumnInfo,
    DatabaseStats,
    ExplainResult,
    IndexInfo,
    QueryResponse,
    RunningQuery,
    SchemaResponse,
    SlowQuery,
    TableStats,
    classify_result_columns_sql,
    normalize_type,
)
from datalic_db_core.security import validate_identifier, quote_identifier
from datalic_clickhouse.read_guard import enforce_clickhouse_read_only, raise_if_not_read_only

from datalic_db_core.read_only import (
    READ_ONLY_ERROR_MSG,
    ReadOnlyViolationError,
    is_destructive_sql,
)
from datalic_db_core import BaseSQLColumnStatsMixin, BaseSQLCohortMixin

from datalic_clickhouse.access_policy import ClickHouseAccessPolicyMixin
from datalic_clickhouse.writeback import ClickHouseWriteMixin

from datalic_clickhouse.prep import ClickHousePrepMixin
from datalic_clickhouse.prep_native import ClickHousePrepNativeMixin
from datalic_clickhouse.rowwrite import ClickhouseRowWriteMixin
from datalic_clickhouse.objects import (
    ClickHouseObjectDDLMixin,
    ClickHouseObjectListMixin,
    ClickHouseObjectSearchMixin,
)


logger = logging.getLogger(__name__)


#: ClickHouse ``readonly`` setting sent with every read: 1 = only read
#: queries, no writes, no DDL, no setting changes from the query text.
READ_ONLY_QUERY_LEVEL = 1


class ClickHouseConnector(
    ClickHouseObjectListMixin,
    ClickHouseObjectDDLMixin,
    ClickHouseObjectSearchMixin,
    BaseSQLColumnStatsMixin,
    BaseSQLCohortMixin,
    ClickHouseAccessPolicyMixin,
    ClickHouseWriteMixin,
    ClickhouseRowWriteMixin,
    ClickHousePrepMixin,
    ClickHousePrepNativeMixin,
):
    """ClickHouse connector with system table monitoring."""

    database_type = "clickhouse"
    # A ClickHouse object is identified by database.table — there is no schema
    # level. The access policy drops the schema from an object key and rejects
    # a grant authored with one.
    OBJECT_REF_LEVELS = 2

    def __init__(self, config: dict[str, Any]) -> None:
        self.config = config
        self._client = None
        self._database = config.get("database", "default")
        self._client_lock = threading.Lock()

    async def _run(self, fn, *args, **kwargs):
        """Run a blocking client call on a worker thread, one call at a time.

        ``clickhouse_driver.Client`` holds one native-protocol connection and
        is not thread-safe: two calls in flight on it fail with "Simultaneous
        queries on single connection detected". Schema reads fan out in
        parallel (``describe_table`` for every table of a dataset), and each
        ``asyncio.to_thread`` lands on a different worker — so every call is
        serialised on this lock.
        """
        lock = self.__dict__.get("_client_lock")
        if lock is None:  # an instance built without __init__ (tests, copies)
            lock = self.__dict__.setdefault("_client_lock", threading.Lock())

        def _locked():
            with lock:
                return fn(*args, **kwargs)

        return await asyncio.to_thread(_locked)

    async def connect(self) -> None:
        if self._client is not None:
            return
        from clickhouse_driver import Client
        self._client = Client(
            host=self.config.get("host", "localhost"),
            port=self.config.get("port", 9000),
            database=self._database,
            user=self.config.get("user") or self.config.get("username", "default"),
            password=(self.config.get("password") or "").strip(),
        )
        await self._run(self._client.execute, "SELECT 1")

    async def disconnect(self) -> None:
        if self._client:
            self._client.disconnect()
            self._client = None

    async def test_connection(self) -> bool:
        try:
            if not self._client:
                await self.connect()
            await self._run(self._client.execute, "SELECT 1")
            return True
        except Exception:
            return False

    async def list_tables(self, schema: str | None = None) -> list[dict[str, str]]:
        """Return tables with their database-qualified canonical form.

        ClickHouse's "schema" concept is "database". The standard
        qualified form is ``database.table`` with backticks for
        identifiers that need escaping (we apply backticks
        unconditionally so the form is safe for tables whose names
        contain hyphens, reserved words, or unusual characters).

        ``schema`` (the parameter / field name) keeps the database
        value so the cross-driver agent tool reads it uniformly.

        Return-item shape:
            {"name": "<bare>", "schema": "<database>",
             "fully_qualified": "`<database>`.`<bare>`"}

        The string is ready to drop verbatim into an
        ``exec_clickhouse`` call.
        """
        db = schema or self._database
        validate_identifier(db, "schema name")
        rows = await self._run(
            self._client.execute,
            f"SHOW TABLES FROM {quote_identifier(db)}",
        )
        names = sorted(r[0] for r in rows)
        return [
            {
                "name": n,
                "schema": db,
                "fully_qualified": f"`{db}`.`{n}`",
            }
            for n in names
        ]

    async def describe_table(self, table: str, schema: str | None = None) -> SchemaResponse:
        validate_identifier(table, "table name")
        rows = await self._run(
            self._client.execute,
            f"DESCRIBE TABLE {quote_identifier(table)}",
        )
        columns = [
            ColumnInfo(
                name=r[0], data_type=normalize_type(r[1]), native_type=r[1],
                nullable="Nullable" in r[1],
                default_value=r[2] if len(r) > 2 and r[2] else None,
                description=r[4] if len(r) > 4 and r[4] else None,
            )
            for r in rows
        ]
        count_rows = await self._run(
            self._client.execute, f"SELECT count() FROM {quote_identifier(table)}"
        )
        row_count = count_rows[0][0] if count_rows else None

        return SchemaResponse(
            name=table, database_type="clickhouse", columns=columns,
            row_count=row_count,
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
            raise ValueError("ClickHouse requires SQL query string")
        enforce_clickhouse_read_only(query)

        direction = (order_dir or "asc").lower()
        if direction not in ("asc", "desc"):
            raise ValueError(
                f"unknown sort direction: {order_dir!r} (expected 'asc' or 'desc')"
            )

        start = time.perf_counter()

        settings = {}
        if timeout_seconds:
            settings["max_execution_time"] = timeout_seconds
        # Defence in depth behind the parser guard: ClickHouse itself refuses
        # writes, DDL and setting changes made inside this query. The server
        # checks the settings sent with the query against the session's
        # (writable) level, so the timeout above still applies alongside it.
        settings["readonly"] = READ_ONLY_QUERY_LEVEL

        # Wrap the user's query in a subquery to bolt on grid-driven ORDER BY /
        # LIMIT / OFFSET. Identifier quoting (ANSI double-quote default) and the
        # ORDER BY / LIMIT n OFFSET m spelling are ClickHouse-dialect and live
        # here, not in the cross-dialect query router.
        # When no sort/offset is requested this is a no-op, preserving the
        # original passthrough behavior byte-for-byte.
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

        result = await self._run(
            self._client.execute, run_query, with_column_types=True, settings=settings,
        )
        elapsed = int((time.perf_counter() - start) * 1000)

        if isinstance(result, tuple) and len(result) == 2:
            rows_data, col_types = result
        else:
            rows_data, col_types = result, []

        columns = [c[0] for c in col_types] if col_types else []
        truncated = max_rows and len(rows_data) > max_rows
        if truncated:
            rows_data = rows_data[:max_rows]

        data = [dict(zip(columns, r)) for r in rows_data] if columns else []
        return QueryResponse(
            columns=columns, rows=data, row_count=len(data),
            execution_time_ms=elapsed, database_type="clickhouse",
            query=query, truncated=bool(truncated),
        )

    async def get_version(self) -> str:
        rows = await self._run(self._client.execute, "SELECT version()")
        return f"ClickHouse {rows[0][0]}" if rows else "ClickHouse"

    async def get_database_stats(self) -> DatabaseStats:
        version = await self.get_version()
        tables = await self.list_tables()
        validate_identifier(self._database, "database name")
        rows = await self._run(
            self._client.execute,
            "SELECT sum(total_bytes), sum(total_rows) FROM system.tables "
            "WHERE database = %(db)s",
            {"db": self._database},
        )
        size_bytes = rows[0][0] or 0 if rows else 0
        return DatabaseStats(
            database_name=self._database, database_type="clickhouse",
            version=version, total_size=_fmt(size_bytes),
            total_size_bytes=size_bytes, table_count=len(tables),
        )

    async def explain(self, query: str | dict | list, analyze: bool = False) -> ExplainResult:
        if not isinstance(query, str):
            raise ValueError("EXPLAIN requires SQL string")
        enforce_clickhouse_read_only(query)
        cmd = "EXPLAIN PIPELINE" if not analyze else "EXPLAIN PLAN"
        rows = await self._run(self._client.execute, f"{cmd} {query}")
        text = "\n".join(r[0] for r in rows) if rows else ""
        return ExplainResult(plan_text=text)

    async def get_indexes(self, table: str, schema: str | None = None) -> list[IndexInfo]:
        validate_identifier(table, "table name")
        rows = await self._run(
            self._client.execute,
            "SELECT name, type, expr FROM system.data_skipping_indices "
            "WHERE database = %(db)s AND table = %(tbl)s",
            {"db": self._database, "tbl": table},
        )
        return [
            IndexInfo(name=r[0], table=table, columns=[r[2]], index_type=r[1])
            for r in rows
        ]

    async def get_table_stats(self, table: str, schema: str | None = None) -> TableStats:
        validate_identifier(table, "table name")
        rows = await self._run(
            self._client.execute,
            "SELECT total_rows, total_bytes, engine, partition_key "
            "FROM system.tables "
            "WHERE database = %(db)s AND name = %(tbl)s",
            {"db": self._database, "tbl": table},
        )
        if not rows:
            return TableStats(name=table)
        r = rows[0]
        return TableStats(
            name=table, row_count=r[0],
            total_size=_fmt(r[1] or 0), total_size_bytes=r[1],
            extra={"engine": r[2], "partition_key": r[3]},
        )

    async def get_ddl(self, table: str, schema: str | None = None) -> str:
        validate_identifier(table, "table name")
        rows = await self._run(
            self._client.execute, f"SHOW CREATE TABLE {quote_identifier(table)}"
        )
        return rows[0][0] if rows else ""

    async def get_slow_queries(self, limit: int = 10) -> list[SlowQuery]:
        limit = int(limit)
        rows = await self._run(
            self._client.execute,
            f"SELECT query, query_duration_ms, read_rows, result_rows, memory_usage "
            f"FROM system.query_log WHERE type = 'QueryFinish' "
            f"ORDER BY query_duration_ms DESC LIMIT {limit}",
        )
        return [
            SlowQuery(
                query=r[0], avg_time_ms=r[1], total_time_ms=r[1],
                calls=1, rows_examined=r[2], rows_returned=r[3],
            )
            for r in rows
        ]

    async def get_running_queries(self) -> list[RunningQuery]:
        rows = await self._run(
            self._client.execute,
            "SELECT query_id, query, elapsed, read_rows, memory_usage, user "
            "FROM system.processes",
        )
        return [
            RunningQuery(
                pid=r[0], query=r[1], state="active",
                duration_ms=r[2] * 1000, user=r[5],
            )
            for r in rows
        ]

    async def sample(self, table: str, limit: int = 5) -> QueryResponse:
        validate_identifier(table, "table name")
        return await self.execute(f"SELECT * FROM {quote_identifier(table)} LIMIT {int(limit)}", max_rows=limit)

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
        ``ORDER BY`` (column quoted in ClickHouse's ANSI double-quote
        default) lets the grid sort.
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
            f"SELECT * FROM {quote_identifier(table)}"
            f"{order_clause} LIMIT {int(limit)} OFFSET {int(offset)}",
            max_rows=limit,
        )

    async def count_rows(self, table: str, schema: str | None = None) -> int:
        """Exact row count (datalic_db_core.SupportsRowCount).

        The browse grid pairs this with read_rows to show the full total. An
        exact COUNT(*) because a paging UI's "row X of N" must be right. The
        table reference matches read_rows' (ANSI double-quote default).
        """
        validate_identifier(table, "table name")
        rows = await self._run(
            self._client.execute, f"SELECT COUNT(*) FROM {quote_identifier(table)}"
        )
        return int(rows[0][0]) if rows else 0

    async def count_query(self, query: str | dict | list) -> int:
        """Exact row count of an arbitrary query result (SupportsQueryCount).

        Lets a SQL console show an exact total instead of "50+ rows". The count
        wraps the user's query as a subquery — ``SELECT COUNT(*) FROM (<q>) AS
        _c`` — so an explicit LIMIT in the query is honored (the count reflects
        the rows the query actually returns). ClickHouse requires a subquery
        alias in FROM; ``AS _c`` is the ClickHouse-dialect spelling used here.
        The subquery wrap lives in this driver, not in the cross-dialect caller.
        """
        if not isinstance(query, str):
            raise ValueError("ClickHouse requires SQL query string")
        self.enforce_read_only(query)
        inner = query.rstrip("; \n\t")
        rows = await self._run(
            self._client.execute, f"SELECT COUNT(*) FROM ({inner}) AS _c"
        )
        return int(rows[0][0]) if rows else 0

    # --- Column Stats (Semantic Layer) ---

    async def _execute_stats_query(self, query: str, params: list | None = None) -> list[dict[str, Any]]:
        result = await self._run(self._client.execute, query, with_column_types=True)
        if isinstance(result, tuple) and len(result) == 2:
            rows_data, col_types = result
        else:
            rows_data, col_types = result, []
        columns = [c[0] for c in col_types] if col_types else []
        return [dict(zip(columns, r)) for r in rows_data]

    def _get_schema(self) -> str:
        return self._database

    def _quote(self, identifier: str) -> str:
        return f"`{identifier}`"

    async def _get_columns(self, table: str, schema: str) -> list[dict[str, str]]:
        rows = await self._execute_stats_query(
            f"SELECT name AS column_name, type AS data_type "
            f"FROM system.columns WHERE database = '{schema}' AND table = '{table}' "
            f"ORDER BY position"
        )
        return rows

    def _avg_expression(self, col: str) -> str:
        return f"AVG(toFloat64({col}))"

    def _cast_to_varchar(self, expr: str) -> str:
        return f"toString({expr})"

    def _build_top_values_query(self, qc: str, qt: str, limit: int = 20) -> str:
        return (
            f"SELECT toString({qc}) AS val, count() AS cnt "
            f"FROM {qt} WHERE {qc} IS NOT NULL "
            f"GROUP BY {qc} ORDER BY cnt DESC LIMIT {limit}"
        )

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

    def enforce_read_only(self, query: str) -> None:
        """Block destructive ClickHouse SQL on read-only.

        ANSI keywords + ClickHouse extras: OPTIMIZE TABLE, SYSTEM
        commands, ATTACH/DETACH, REPLACE PARTITION, dictionary DDL.
        Distributed engine and remote() function are federation routes
        (logged).
        """
        # Structural guard first: one parsed read statement, no write
        # or side-effecting function anywhere in the tree.
        raise_if_not_read_only(query)
        if is_destructive_sql(query, dialect="clickhouse"):
            raise ReadOnlyViolationError(READ_ONLY_ERROR_MSG)
        if _CH_DESTRUCTIVE_REGEX.search(query):
            raise ReadOnlyViolationError(READ_ONLY_ERROR_MSG)
        if _CH_FEDERATION_REGEX.search(query):
            logger.warning(
                "ClickHouse remote()/Distributed engine detected — "
                "federation route ()."
            )

    async def introspect_scope(self) -> dict:
        """Returns ClickHouse DBs (filters system + INFORMATION_SCHEMA)."""
        await self.connect()
        databases: list[dict[str, Any]] = []
        try:
            rows = await self._query("SHOW DATABASES")
            for r in rows:
                db_name = r[0] if isinstance(r, (list, tuple)) else r
                if db_name in _CH_SYSTEM_DBS:
                    continue
                databases.append({
                    "name": db_name,
                    "schema_count": 1,
                    "table_count": 0,
                })
        except Exception as e:
            logger.warning("introspect_scope failed: %s", e, exc_info=True)
        return {"databases": databases, "objects": []}


# ── Dialect-specific destructive surface ───────────────────────────
import re as _re  # noqa: E402

_CH_SYSTEM_DBS = frozenset({"system", "INFORMATION_SCHEMA", "information_schema"})

_CH_DESTRUCTIVE_REGEX = _re.compile(
    r"(?:^|;)\s*(?:"
    r"OPTIMIZE\s+TABLE|"
    r"SYSTEM\s+|"  # SYSTEM RELOAD, SYSTEM DROP, SYSTEM RESTART, etc.
    r"ATTACH\s+|DETACH\s+|"
    r"REPLACE\s+PARTITION|"
    r"CREATE\s+(?:OR\s+REPLACE\s+)?(?:DICTIONARY|MATERIALIZED\s+VIEW)|"
    r"ALTER\s+(?:DICTIONARY)|"
    r"DROP\s+(?:DICTIONARY|MATERIALIZED\s+VIEW)"
    r")",
    _re.IGNORECASE | _re.MULTILINE,
)
_CH_FEDERATION_REGEX = _re.compile(
    r"\b(?:remote|remoteSecure|url|cluster)\s*\(",
    _re.IGNORECASE,
)


def _fmt(n: int) -> str:
    for u in ("B", "KB", "MB", "GB", "TB"):
        if n < 1024:
            return f"{n:.1f} {u}" if n != int(n) else f"{n} {u}"
        n /= 1024
    return f"{n:.1f} PB"
