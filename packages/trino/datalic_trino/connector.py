"""
Trino connector — wraps trino-python-client with datalic-db-core unified interface.

Uses trino.dbapi (sync PEP-249 driver) wrapped with ThreadPoolExecutor for async.
"""

from __future__ import annotations

import asyncio
import json
import logging
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Any

import trino

from datalic_db_core import (
    ColumnInfo,
    ColumnStats,
    DatabaseStats,
    ExplainResult,
    QueryResponse,
    SchemaResponse,
    TableStats,
    classify_result_columns_sql,
    normalize_type,
)
from datalic_db_core.security import validate_identifier, quote_identifier
from datalic_trino.read_guard import enforce_trino_read_only, raise_if_not_read_only

from datalic_db_core.read_only import (
    READ_ONLY_ERROR_MSG,
    ReadOnlyViolationError,
    is_destructive_sql,
)
from datalic_db_core import BaseSQLColumnStatsMixin, BaseSQLCohortMixin

from datalic_trino.access_policy import TrinoAccessPolicyMixin
from datalic_trino.objects import (
    TrinoObjectDDLMixin,
    TrinoObjectListMixin,
    TrinoObjectSearchMixin,
)
from datalic_trino.writeback import TrinoWriteMixin
from datalic_trino.rowwrite import TrinoRowWriteMixin

from datalic_trino.prep import TrinoPrepMixin
from datalic_trino.prep_native import TrinoPrepNativeMixin


logger = logging.getLogger(__name__)

_executor = ThreadPoolExecutor(max_workers=4)


class TrinoConnector(
    BaseSQLColumnStatsMixin,
    BaseSQLCohortMixin,
    TrinoObjectListMixin,
    TrinoObjectDDLMixin,
    TrinoObjectSearchMixin,
    TrinoWriteMixin,
    TrinoRowWriteMixin,
    TrinoAccessPolicyMixin,
    TrinoPrepMixin,
    TrinoPrepNativeMixin,
):
    """Trino distributed SQL connector with explain, stats, sampling, and column stats."""

    database_type = "trino"

    def __init__(self, config: dict[str, Any]) -> None:
        self.config = config
        self._conn: Any | None = None
        self._host = config.get("host", "localhost")
        self._port = config.get("port", 8080)
        self._user = config.get("user", "datalic")
        self._catalog = config.get("catalog", "memory")
        self._schema = config.get("schema", "default")
        self._http_scheme = config.get("http_scheme", "http")
        self._auth = config.get("auth")

    # --- Connection ---

    async def connect(self) -> None:
        if self._conn is not None:
            return
        loop = asyncio.get_running_loop()
        self._conn = await loop.run_in_executor(_executor, self._create_connection)

    def _create_connection(self) -> Any:
        kwargs: dict[str, Any] = {
            "host": self._host,
            "port": self._port,
            "user": self._user,
            "catalog": self._catalog,
            "schema": self._schema,
            "http_scheme": self._http_scheme,
        }
        if self._auth:
            kwargs["auth"] = self._auth
        conn = trino.dbapi.connect(**kwargs)
        # Verify connectivity
        cur = conn.cursor()
        cur.execute("SELECT 1")
        cur.fetchone()
        return conn

    async def disconnect(self) -> None:
        if self._conn:
            loop = asyncio.get_running_loop()
            await loop.run_in_executor(_executor, self._conn.close)
            self._conn = None

    async def test_connection(self) -> bool:
        try:
            if not self._conn:
                await self.connect()
            rows = await self._run("SELECT 1")
            return len(rows) > 0
        except Exception:
            return False

    # --- Internal helpers ---

    async def _run(self, sql: str) -> list[tuple]:
        loop = asyncio.get_running_loop()
        return await loop.run_in_executor(_executor, self._execute_sync, sql)

    def _execute_sync(self, sql: str) -> list[tuple]:
        cur = self._conn.cursor()
        cur.execute(sql)
        return cur.fetchall()

    async def _run_with_description(self, sql: str) -> tuple[list[tuple], list]:
        loop = asyncio.get_running_loop()
        return await loop.run_in_executor(_executor, self._execute_with_desc_sync, sql)

    def _execute_with_desc_sync(self, sql: str) -> tuple[list[tuple], list]:
        cur = self._conn.cursor()
        cur.execute(sql)
        rows = cur.fetchall()
        description = cur.description or []
        return rows, description

    # --- Schema ---

    async def list_tables(self, schema: str | None = None) -> list[dict[str, str]]:
        """Return tables with their schema-qualified canonical form.

        Trino uses 3-part ``catalog.schema.table`` naming when a
        catalog is in scope, 2-part ``schema.table`` otherwise. ANSI
        double-quote preserves identifier case and works in every
        SELECT / JOIN / DDL clause.

        Return-item shape:
            {"name": "<bare>", "schema": "<schema>",
             "fully_qualified": '"<catalog>"."<schema>"."<bare>"'}

        The string is ready to drop verbatim into an ``exec_trino``
        call. Consumers that only need bare names extract
        ``item["name"]`` at the point of use.
        """
        s = schema or self._schema
        catalog = getattr(self, "_catalog", None)
        rows = await self._run(f"SHOW TABLES FROM {self._catalog}.{s}")
        names = sorted(row[0] for row in rows)
        if catalog:
            return [
                {
                    "name": n,
                    "schema": s,
                    "fully_qualified": f'"{catalog}"."{s}"."{n}"',
                }
                for n in names
            ]
        return [
            {
                "name": n,
                "schema": s,
                "fully_qualified": f'"{s}"."{n}"',
            }
            for n in names
        ]

    async def list_schemas(self) -> list[str]:
        rows = await self._run(f"SHOW SCHEMAS FROM {self._catalog}")
        return sorted(row[0] for row in rows)

    async def describe_table(self, table: str, schema: str | None = None) -> SchemaResponse:
        validate_identifier(table, "table name")
        s = schema or self._schema
        fqn = f"{self._catalog}.{s}.{table}"
        rows = await self._run(f"SHOW COLUMNS FROM {fqn}")

        columns = []
        for row in rows:
            col_name = row[0]
            col_type = row[1] if len(row) > 1 else "unknown"
            columns.append(ColumnInfo(
                name=col_name,
                data_type=normalize_type(col_type),
                native_type=col_type,
            ))

        count = None
        try:
            count_rows = await self._run(f"SELECT count(*) FROM {fqn}")
            if count_rows:
                count = count_rows[0][0]
        except Exception:
            pass

        return SchemaResponse(
            name=table, database_type="trino", columns=columns,
            row_count=count, table_type="TABLE",
        )

    # --- Query ---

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
            raise ValueError("Trino requires SQL query strings")

        enforce_trino_read_only(query)

        direction = (order_dir or "asc").lower()
        if direction not in ("asc", "desc"):
            raise ValueError(
                f"unknown sort direction: {order_dir!r} (expected 'asc' or 'desc')"
            )

        run_query = query
        # Grid-driven sort/paging: subquery-wrap so a trailing ORDER BY / OFFSET /
        # LIMIT attaches cleanly. Trino spells the tail as
        # `ORDER BY ... OFFSET m LIMIT n` — OFFSET precedes LIMIT, the opposite
        # of Postgres' `LIMIT n OFFSET m`. ANSI double-quote column quoting.
        # That dialect detail stays here, not in the cross-dialect query router
        #. When no sort/offset is requested the
        # original query passes through byte-for-byte unchanged.
        if order_by or offset:
            clauses = ""
            if order_by:
                validate_identifier(order_by, "order_by column")
                clauses += f" ORDER BY {quote_identifier(order_by)} {direction.upper()}"
            if offset:
                clauses += f" OFFSET {int(offset)}"
            if max_rows:
                clauses += f" LIMIT {int(max_rows) + 1}"
            run_query = f"SELECT * FROM ({query}){clauses}"

        start = time.perf_counter()
        raw_rows, description = await self._run_with_description(run_query)
        elapsed = int((time.perf_counter() - start) * 1000)

        columns = [desc[0] for desc in description] if description else []
        rows = [dict(zip(columns, row)) for row in raw_rows[:max_rows]]

        return QueryResponse(
            columns=columns, rows=rows, row_count=len(rows),
            execution_time_ms=elapsed, database_type="trino",
            query=query, truncated=len(raw_rows) > max_rows,
        )

    # --- Metadata ---

    async def get_version(self) -> str:
        try:
            rows = await self._run(
                "SELECT node_version FROM system.runtime.nodes LIMIT 1"
            )
            if rows:
                return f"Trino {rows[0][0]}"
        except Exception:
            pass
        return "Trino (unknown version)"

    async def get_database_stats(self) -> DatabaseStats:
        version = await self.get_version()

        table_count = 0
        try:
            tables = await self.list_tables()
            table_count = len(tables)
        except Exception:
            pass

        extra: dict[str, Any] = {"catalog": self._catalog, "schema": self._schema}
        try:
            nodes = await self._run(
                "SELECT count(*) FROM system.runtime.nodes"
            )
            if nodes:
                extra["node_count"] = nodes[0][0]
        except Exception:
            pass

        return DatabaseStats(
            database_name=self._catalog,
            database_type="trino",
            version=version,
            table_count=table_count,
            extra=extra,
        )

    # --- EXPLAIN ---

    async def explain(self, query: str | dict | list, analyze: bool = False) -> ExplainResult:
        if not isinstance(query, str):
            raise ValueError("Trino requires SQL query strings for EXPLAIN")

        # Security: validate query is read-only before passing to EXPLAIN
        enforce_trino_read_only(query)

        try:
            rows = await self._run(f"EXPLAIN (FORMAT JSON) {query}")
            plan_text = rows[0][0] if rows else ""
            plan_json = json.loads(plan_text) if plan_text else None
        except Exception:
            rows = await self._run(f"EXPLAIN {query}")
            plan_text = "\n".join(row[0] for row in rows) if rows else ""
            plan_json = None

        return ExplainResult(plan_text=plan_text, plan_json=plan_json)

    # --- Table Stats ---

    async def get_table_stats(self, table: str, schema: str | None = None) -> TableStats:
        s = schema or self._schema
        fqn = f"{self._catalog}.{s}.{table}"

        row_count = None
        extra: dict[str, Any] = {}
        try:
            rows = await self._run(f"SHOW STATS FOR {fqn}")
            for row in rows:
                col_name = row[0] if row else None
                if col_name is None and len(row) > 6:
                    row_count = int(row[6]) if row[6] is not None else None
                if col_name:
                    extra[f"col_{col_name}_ndv"] = row[2] if len(row) > 2 else None
        except Exception:
            pass

        if row_count is None:
            try:
                count_rows = await self._run(f"SELECT count(*) FROM {fqn}")
                if count_rows:
                    row_count = count_rows[0][0]
            except Exception:
                pass

        return TableStats(name=table, row_count=row_count, extra=extra)

    # --- Sample ---

    async def sample(self, table: str, limit: int = 5) -> QueryResponse:
        validate_identifier(table, "table name")
        s = self._schema
        fqn = f"{self._catalog}.{s}.{table}"
        query = f"SELECT * FROM {fqn} TABLESAMPLE BERNOULLI(10) LIMIT {limit}"
        return await self.execute(query, max_rows=limit)

    async def read_rows(
        self, table: str, limit: int, offset: int = 0,
        order_by: str | None = None, order_dir: str = "asc",
    ) -> QueryResponse:
        """Deterministic full read (datalic_db_core.SupportsRowRead).

        Unlike :meth:`sample` (which uses ``TABLESAMPLE`` and returns only a
        statistical subset), this returns the actual rows so callers like
        data-diff that need every row of a small table get them. Trino
        spells the tail ``ORDER BY ... OFFSET m LIMIT n`` (OFFSET before
        LIMIT) with ANSI double-quote column quoting — that dialect detail
        lives here. ``order_by`` / ``order_dir``
        let a table-browse grid sort by a column.
        """
        validate_identifier(table, "table name")
        direction = (order_dir or "asc").lower()
        if direction not in ("asc", "desc"):
            raise ValueError(
                f"unknown sort direction: {order_dir!r} (expected 'asc' or 'desc')"
            )
        fqn = f"{self._catalog}.{self._schema}.{table}"
        order = ""
        if order_by:
            validate_identifier(order_by, "order_by column")
            order = f" ORDER BY {quote_identifier(order_by)} {direction.upper()}"
        query = f"SELECT * FROM {fqn}{order} OFFSET {int(offset)} LIMIT {int(limit)}"
        return await self.execute(query, max_rows=limit)

    async def count_rows(self, table: str, schema: str | None = None) -> int:
        """Exact row count (datalic_db_core.SupportsRowCount).

        The browse grid pairs this with read_rows to show the full total. An
        exact COUNT(*) over the catalog/schema/table fqn (same fqn style as
        read_rows) — a paging UI's "row X of N" must be right.
        """
        s = schema or self._schema
        validate_identifier(table, "table name")
        fqn = f"{self._catalog}.{s}.{table}"
        rows = await self._run(f"SELECT COUNT(*) FROM {fqn}")
        return int(rows[0][0]) if rows else 0

    async def count_query(self, query: str | dict | list) -> int:
        """Exact row count of an arbitrary query result (SupportsQueryCount).

        Lets a SQL console show an exact total instead of "50+ rows". The count
        wraps the user's query as a subquery — ``SELECT COUNT(*) FROM (<q>) AS
        _c`` — so an explicit LIMIT in the query is honored and the returned
        total reflects the rows the query actually returns. Trino does not
        accept a trailing semicolon, so it is stripped before wrapping. The
        subquery alias spelling and the strip logic are Trino-dialect and live
        here, not in the cross-dialect caller.
        """
        if not isinstance(query, str):
            raise ValueError("Trino requires SQL query string")
        self.enforce_read_only(query)
        inner = query.rstrip("; \n\t")
        rows = await self._run(f"SELECT COUNT(*) FROM ({inner}) AS _c")
        return int(rows[0][0])

    # --- Column Stats (Semantic Layer) ---

    async def _execute_stats_query(self, query: str, params: list | None = None) -> list[dict[str, Any]]:
        raw_rows, description = await self._run_with_description(query)
        columns = [desc[0] for desc in description] if description else []
        return [dict(zip(columns, row)) for row in raw_rows]

    def _get_schema(self) -> str:
        return self._schema

    def _quote(self, identifier: str) -> str:
        return f'"{identifier}"'

    async def _get_columns(self, table: str, schema: str) -> list[dict[str, str]]:
        fqn = f"{self._catalog}.{schema}.{table}"
        rows = await self._run(f"SHOW COLUMNS FROM {fqn}")
        return [{"column_name": row[0], "data_type": row[1] if len(row) > 1 else "unknown"} for row in rows]

    async def get_column_stats(
        self, table: str, schema: str | None = None
    ) -> dict[str, ColumnStats]:
        schema = schema or self._schema
        validate_identifier(table, "table name")
        fqn = f'{self._catalog}."{schema}"."{table}"'

        result: dict[str, ColumnStats] = {}

        # Total rows
        try:
            rows = await self._run(f"SELECT count(*) FROM {fqn}")
            total_rows = rows[0][0] if rows else 0
        except Exception:
            return result

        # Column list
        try:
            col_rows = await self._run(f"SHOW COLUMNS FROM {self._catalog}.{schema}.{table}")
        except Exception:
            return result

        for col_row in col_rows:
            col_name = col_row[0]
            col_type = col_row[1].lower() if len(col_row) > 1 else "unknown"
            qc = f'"{col_name}"'
            stats = ColumnStats(total_count=total_rows)

            try:
                rows = await self._run(
                    f"SELECT approx_distinct({qc}), "
                    f"SUM(CASE WHEN {qc} IS NULL THEN 1 ELSE 0 END) "
                    f"FROM {fqn}"
                )
                if rows:
                    stats.distinct_count = int(rows[0][0] or 0)
                    stats.null_count = int(rows[0][1] or 0)
                    stats.null_percentage = stats.null_count / total_rows if total_rows > 0 else 0
                    stats.is_unique = stats.distinct_count >= (total_rows - stats.null_count) * 0.99
                    stats.is_categorical = 0 < stats.distinct_count <= 50
            except Exception:
                pass

            if col_type in ("integer", "bigint", "smallint", "tinyint", "double", "real", "decimal"):
                try:
                    rows = await self._run(
                        f"SELECT MIN({qc}), MAX({qc}), AVG(CAST({qc} AS DOUBLE)) "
                        f"FROM {fqn}"
                    )
                    if rows and rows[0][0] is not None:
                        stats.min_value = rows[0][0]
                        stats.max_value = rows[0][1]
                        stats.avg_value = float(rows[0][2]) if rows[0][2] is not None else None
                except Exception:
                    pass
            elif col_type in ("date", "timestamp", "timestamp with time zone"):
                try:
                    rows = await self._run(
                        f"SELECT CAST(MIN({qc}) AS VARCHAR), CAST(MAX({qc}) AS VARCHAR) "
                        f"FROM {fqn}"
                    )
                    if rows and rows[0][0] is not None:
                        stats.min_value = rows[0][0]
                        stats.max_value = rows[0][1]
                except Exception:
                    pass

            if stats.is_categorical:
                try:
                    rows = await self._run(
                        f"SELECT CAST({qc} AS VARCHAR) AS val, COUNT(*) AS cnt "
                        f"FROM {fqn} WHERE {qc} IS NOT NULL "
                        f"GROUP BY {qc} ORDER BY cnt DESC LIMIT 20"
                    )
                    if rows:
                        stats.sample_values = [
                            {"value": r[0], "count": int(r[1]),
                             "pct": round(int(r[1]) / total_rows * 100, 1) if total_rows > 0 else 0}
                            for r in rows
                        ]
                except Exception:
                    pass

            result[col_name] = stats

        return result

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
        """ANSI + Trino specifics.

        Trino's whole purpose is federated query (cross-catalog joins);
        federation is inherent. We log multi-catalog references but
        cannot enforce isolation — defense-in-depth applies.
        """
        # Structural guard first: one parsed read statement, no write
        # or side-effecting function anywhere in the tree.
        raise_if_not_read_only(query)
        if is_destructive_sql(query, dialect="trino"):
            raise ReadOnlyViolationError(READ_ONLY_ERROR_MSG)
        if _TRINO_DESTRUCTIVE_REGEX.search(query):
            raise ReadOnlyViolationError(READ_ONLY_ERROR_MSG)

    async def introspect_scope(self) -> dict:
        """Returns Trino catalogs (filters system/tpch/tpcds/etc.).

        Every catalog is tagged is_federation_route=True:
        Trino is federation-by-design.
        """
        await self.connect()
        databases: list[dict[str, Any]] = []
        try:
            rows = await self._execute_query("SHOW CATALOGS")
            for r in rows:
                cat = r[0] if isinstance(r, (list, tuple)) else r
                if cat in _TRINO_SYSTEM_CATALOGS:
                    continue
                databases.append({
                    "name": cat,
                    "schema_count": 0,
                    "table_count": 0,
                })
        except Exception as e:
            logger.warning("introspect_scope failed: %s", e, exc_info=True)
        return {"databases": databases, "objects": []}


import re as _re  # noqa: E402

_TRINO_SYSTEM_CATALOGS = frozenset({"system", "tpch", "tpcds", "memory", "jmx"})

_TRINO_DESTRUCTIVE_REGEX = _re.compile(
    r"(?:^|;)\s*(?:"
    r"INSERT\s+INTO|MERGE\s+|DELETE\s+FROM|UPDATE\s+|"
    r"CREATE\s+TABLE\s+\w+\s+AS|"
    r"CALL\s+|"
    r"GRANT\s+|REVOKE\s+|"
    r"CREATE\s+(?:ROLE|USER)|DROP\s+(?:ROLE|USER)"
    r")",
    _re.IGNORECASE | _re.MULTILINE,
)


class PrestoConnector(TrinoConnector):
    """Presto connector — same wire protocol as Trino."""

    database_type = "presto"

    def __init__(self, config: dict[str, Any]) -> None:
        super().__init__(config)
