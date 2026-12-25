"""
Databricks connector — wraps databricks-sql-connector with datalic-db-core interface.


"""

from __future__ import annotations

import asyncio
import logging
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Any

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
from datalic_databricks.read_guard import enforce_databricks_read_only, raise_if_not_read_only

from datalic_db_core.read_only import (
    READ_ONLY_ERROR_MSG,
    ReadOnlyViolationError,
    is_destructive_sql,
)

from datalic_db_core import BaseSQLColumnStatsMixin, BaseSQLCohortMixin

from datalic_databricks.access_policy import DatabricksAccessPolicyMixin
from datalic_databricks.writeback import DatabricksWriteMixin
from datalic_databricks.rowwrite import DatabricksRowWriteMixin

from datalic_databricks.prep import DatabricksPrepMixin
from datalic_databricks.prep_native import DatabricksPrepNativeMixin
from datalic_databricks.objects import (
    DatabricksObjectListMixin,
    DatabricksObjectDDLMixin,
    DatabricksObjectSearchMixin,
)


logger = logging.getLogger(__name__)
_executor = ThreadPoolExecutor(max_workers=4)


class DatabricksConnector(
    DatabricksAccessPolicyMixin,
    DatabricksWriteMixin,
    DatabricksRowWriteMixin,
    DatabricksPrepMixin,
    DatabricksPrepNativeMixin,
    DatabricksObjectListMixin,
    DatabricksObjectDDLMixin,
    DatabricksObjectSearchMixin,
    BaseSQLColumnStatsMixin,
    BaseSQLCohortMixin,
):
    """Databricks SQL connector with Unity Catalog support."""

    database_type = "databricks"

    def __init__(self, config: dict[str, Any]) -> None:
        self.config = config
        self._conn = None
        self._catalog = config.get("catalog", "main")
        self._schema = config.get("schema", "default")

    async def _run(self, fn, *args):
        loop = asyncio.get_event_loop()
        return await loop.run_in_executor(_executor, fn, *args)

    async def connect(self) -> None:
        if self._conn is not None:
            return
        from databricks import sql as dbsql
        self._conn = self._conn or await self._run(
            lambda: dbsql.connect(
                server_hostname=self.config["server_hostname"],
                http_path=self.config["http_path"],
                access_token=self.config.get("access_token", ""),
            )
        )

    async def disconnect(self) -> None:
        if self._conn:
            await self._run(self._conn.close)
            self._conn = None

    async def test_connection(self) -> bool:
        try:
            if not self._conn:
                await self.connect()
            r = await self._run(lambda: self._conn.cursor().execute("SELECT 1").fetchone())
            return r is not None
        except Exception:
            return False

    async def list_tables(
        self, schema: str | None = None,
    ) -> list[dict[str, str]]:
        """Return tables with their schema-qualified canonical form.

        Databricks uses Unity Catalog 3-part naming
        (``catalog.schema.table``) or 2-part naming
        (``schema.table``) when no catalog is in scope. The
        qualified form uses backticks around each segment — the
        Spark-SQL standard — which round-trips through every
        SELECT / JOIN / DDL.

        Return-item shape:
            {"name": "<bare>", "schema": "<schema>",
             "fully_qualified": '`<catalog>`.`<schema>`.`<bare>`'}

        The ``fully_qualified`` string is ready to drop verbatim
        into an ``exec_databricks`` call. Consumers that only need
        bare names extract ``item["name"]``.
        """
        schema = schema or self._schema
        validate_identifier(schema, "schema name")
        catalog = getattr(self, "_catalog", None)
        if catalog:
            validate_identifier(catalog, "catalog name")
            def _list_3part():
                cur = self._conn.cursor()
                cur.execute(f"SHOW TABLES IN {catalog}.{schema}")
                return [r[1] for r in cur.fetchall()]
            names = await self._run(_list_3part)
            return [
                {
                    "name": n,
                    "schema": schema,
                    "fully_qualified": f"`{catalog}`.`{schema}`.`{n}`",
                }
                for n in names
            ]

        def _list_2part():
            cur = self._conn.cursor()
            cur.execute(f"SHOW TABLES IN {schema}")
            return [r[1] for r in cur.fetchall()]
        names = await self._run(_list_2part)
        return [
            {
                "name": n,
                "schema": schema,
                "fully_qualified": f"`{schema}`.`{n}`",
            }
            for n in names
        ]

    async def describe_table(self, table: str, schema: str | None = None) -> SchemaResponse:
        schema = schema or self._schema
        validate_identifier(table, "table name")
        validate_identifier(schema, "schema name")
        validate_identifier(self._catalog, "catalog name")
        full = f"{self._catalog}.{schema}.{table}"
        def _describe():
            cur = self._conn.cursor()
            cur.execute(f"DESCRIBE TABLE {full}")
            return cur.fetchall()
        rows = await self._run(_describe)

        columns = [
            ColumnInfo(
                name=r[0], data_type=normalize_type(r[1]), native_type=r[1],
                nullable=True, description=r[2] if len(r) > 2 else None,
            )
            for r in rows if r[0] and not r[0].startswith("#")
        ]
        return SchemaResponse(name=table, database_type="databricks", columns=columns)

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
            raise ValueError("Databricks requires SQL query string")
        enforce_databricks_read_only(query)

        direction = (order_dir or "asc").lower()
        if direction not in ("asc", "desc"):
            raise ValueError(
                f"unknown sort direction: {order_dir!r} (expected 'asc' or 'desc')"
            )

        start = time.perf_counter()
        q = query
        # Grid-driven sort/paging: subquery-wrap so a trailing ORDER BY / LIMIT /
        # OFFSET attaches cleanly. Databricks SQL uses backtick identifier
        # quoting and `LIMIT n OFFSET m` — that dialect detail stays here, not in
        # the cross-dialect router. With no sort/offset the default path
        # below is unchanged.
        if order_by or offset:
            clauses = ""
            if order_by:
                validate_identifier(order_by, "order_by column")
                clauses += f" ORDER BY {quote_identifier(order_by, '`')} {direction.upper()}"
            if max_rows:
                clauses += f" LIMIT {int(max_rows) + 1}"
            if offset:
                clauses += f" OFFSET {int(offset)}"
            q = f"SELECT * FROM ({query}){clauses}"
        elif max_rows and "LIMIT" not in query.upper():
            q = f"{query} LIMIT {max_rows + 1}"

        def _exec():
            cur = self._conn.cursor()
            cur.execute(q)
            rows = cur.fetchall()
            columns = [d[0] for d in cur.description] if cur.description else []
            return columns, rows

        columns, rows = await self._run(_exec)
        elapsed = int((time.perf_counter() - start) * 1000)
        truncated = max_rows and len(rows) > max_rows
        if truncated:
            rows = rows[:max_rows]

        data = [dict(zip(columns, r)) for r in rows] if columns else []
        return QueryResponse(
            columns=columns, rows=data, row_count=len(data),
            execution_time_ms=elapsed, database_type="databricks",
            query=query, truncated=bool(truncated),
        )

    async def get_version(self) -> str:
        try:
            r = await self.execute("SELECT current_version()", max_rows=1)
            return f"Databricks {r.rows[0].get('current_version()', 'unknown')}" if r.rows else "Databricks"
        except Exception:
            return "Databricks"

    async def get_database_stats(self) -> DatabaseStats:
        version = await self.get_version()
        tables = await self.list_tables()
        return DatabaseStats(
            database_name=f"{self._catalog}.{self._schema}",
            database_type="databricks", version=version,
            table_count=len(tables),
        )

    async def explain(self, query: str | dict | list, analyze: bool = False) -> ExplainResult:
        if not isinstance(query, str):
            raise ValueError("EXPLAIN requires SQL string")
        enforce_databricks_read_only(query)
        r = await self.execute(f"EXPLAIN {query}", max_rows=10000)
        text = "\n".join(row.get("plan", str(row)) for row in r.rows)
        return ExplainResult(plan_text=text)

    async def get_table_stats(self, table: str, schema: str | None = None) -> TableStats:
        schema = schema or self._schema
        validate_identifier(table, "table name")
        full = f"{self._catalog}.{schema}.{table}"
        try:
            r = await self.execute(f"DESCRIBE DETAIL {full}", max_rows=1)
            if r.rows:
                row = r.rows[0]
                return TableStats(
                    name=table, row_count=row.get("numFiles"),
                    total_size=_fmt(row.get("sizeInBytes", 0)),
                    total_size_bytes=row.get("sizeInBytes"),
                    extra={"format": row.get("format"), "numFiles": row.get("numFiles")},
                )
        except Exception:
            pass
        return TableStats(name=table)

    async def get_ddl(self, table: str, schema: str | None = None) -> str:
        schema = schema or self._schema
        validate_identifier(table, "table name")
        full = f"{self._catalog}.{schema}.{table}"
        r = await self.execute(f"SHOW CREATE TABLE {full}", max_rows=100)
        return "\n".join(row.get("createtab_stmt", str(row)) for row in r.rows)

    async def sample(self, table: str, limit: int = 5) -> QueryResponse:
        validate_identifier(table, "table name")
        full = f"{self._catalog}.{self._schema}.{table}"
        return await self.execute(f"SELECT * FROM {full} LIMIT {int(limit)}", max_rows=limit)

    async def read_rows(
        self, table: str, limit: int, offset: int = 0,
        order_by: str | None = None, order_dir: str = "asc",
    ) -> QueryResponse:
        """Deterministic offset read (datalic_db_core.SupportsRowRead).

        sample() with OFFSET so the data-preview grid can page through the
        whole table instead of re-showing the first page. An optional ORDER BY
        (backtick-quoted column, Databricks dialect) makes paging stable when
        the grid sorts.
        """
        validate_identifier(table, "table name")
        full = f"{self._catalog}.{self._schema}.{table}"
        order = ""
        if order_by:
            validate_identifier(order_by, "order_by column")
            direction = (order_dir or "asc").lower()
            if direction not in ("asc", "desc"):
                raise ValueError(
                    f"unknown sort direction: {order_dir!r} (expected 'asc' or 'desc')"
                )
            order = f" ORDER BY {quote_identifier(order_by, '`')} {direction.upper()}"
        return await self.execute(
            f"SELECT * FROM {full}{order} LIMIT {int(limit)} OFFSET {int(offset)}",
            max_rows=limit,
        )

    async def count_rows(self, table: str, schema: str | None = None) -> int:
        """Exact row count (datalic_db_core.SupportsRowCount).

        Pairs with read_rows so the browse grid can show the full total via an
        exact ``COUNT(*)`` over the catalog/schema-qualified table.
        """
        validate_identifier(table, "table name")
        s = schema or self._schema
        full = f"{self._catalog}.{s}.{table}"

        def _count():
            cur = self._conn.cursor()
            cur.execute(f"SELECT COUNT(*) FROM {full}")
            row = cur.fetchone()
            return int(row[0]) if row else 0

        return await self._run(_count)

    async def count_query(self, query: str | dict | list) -> int:
        """Exact row count of an arbitrary query result (SupportsQueryCount).

        Lets a SQL console show an exact total instead of "50+ rows". The
        count wraps the user's query as a subquery —
        ``SELECT COUNT(*) FROM (<q>) AS _c`` — so an explicit LIMIT inside
        the query is honored (the count reflects the rows the query actually
        returns). The subquery alias ``_c`` and backtick-free wrapping are
        Spark SQL / Databricks dialect and live here, not in the cross-dialect
        caller.
        """
        if not isinstance(query, str):
            raise ValueError("Databricks requires SQL query string")
        self.enforce_read_only(query)
        inner = query.rstrip("; \n\t")

        def _count():
            cur = self._conn.cursor()
            cur.execute(f"SELECT COUNT(*) FROM ({inner}) AS _c")
            row = cur.fetchone()
            return int(row[0]) if row else 0

        return await self._run(_count)

    # =========================================================================
    # BaseSQLColumnStatsMixin plumbing (for analyze_column)
    # =========================================================================
    #
    # Databricks SQL uses backtick identifier quoting. Override _quote so
    # generated SQL hits Databricks' parser correctly. _execute_stats_query
    # bridges the mixin's async surface to the sync databricks-sql cursor
    # via the connector's existing _run helper (thread pool).

    async def _execute_stats_query(
        self, query: str, params: list | None = None
    ) -> list[dict[str, Any]]:
        """Run a stats query via the cursor; return list[dict]."""
        if self._conn is None:
            await self.connect()

        def _go():
            cur = self._conn.cursor()
            if params:
                cur.execute(query, params)
            else:
                cur.execute(query)
            rows = cur.fetchall()
            cols = [d[0] for d in cur.description] if cur.description else []
            return cols, rows

        cols, rows = await self._run(_go)
        return [dict(zip(cols, r)) for r in rows]

    @staticmethod
    def _quote(name: str) -> str:
        """Databricks SQL identifier quoting: ``` `name` ``` (backtick)."""
        return "`" + str(name).replace("`", "``") + "`"

    # --- Column Stats (Semantic Layer) ---

    async def get_column_stats(
        self, table: str, schema: str | None = None
    ) -> dict[str, ColumnStats]:
        """Get per-column statistics for Databricks using APPROX_COUNT_DISTINCT."""
        schema = schema or self._schema
        validate_identifier(table, "table name")
        validate_identifier(schema, "schema name")
        validate_identifier(self._catalog, "catalog name")

        result: dict[str, ColumnStats] = {}
        full = f"{self._catalog}.{schema}.{table}"

        def _stats():
            cur = self._conn.cursor()
            try:
                cur.execute(f"SELECT COUNT(*) FROM {full}")
                total_rows = cur.fetchone()[0] or 0

                cur.execute(f"DESCRIBE TABLE {full}")
                col_rows = [r for r in cur.fetchall() if r[0] and not r[0].startswith("#")]

                stats_result = {}
                for col_row in col_rows:
                    col_name = col_row[0]
                    col_type = col_row[1].lower()
                    qc = f"`{col_name}`"
                    stats = ColumnStats(total_count=total_rows)

                    if col_type in ("struct", "map", "array"):
                        stats_result[col_name] = stats
                        continue

                    try:
                        cur.execute(
                            f"SELECT APPROX_COUNT_DISTINCT({qc}), "
                            f"SUM(CASE WHEN {qc} IS NULL THEN 1 ELSE 0 END) "
                            f"FROM {full}"
                        )
                        r = cur.fetchone()
                        if r:
                            stats.distinct_count = int(r[0] or 0)
                            stats.null_count = int(r[1] or 0)
                            stats.null_percentage = stats.null_count / total_rows if total_rows > 0 else 0
                            stats.is_unique = stats.distinct_count >= (total_rows - stats.null_count) * 0.99
                            stats.is_categorical = 0 < stats.distinct_count <= 50
                    except Exception:
                        pass

                    if col_type in ("int", "bigint", "smallint", "tinyint",
                                    "float", "double", "decimal"):
                        try:
                            cur.execute(
                                f"SELECT MIN({qc}), MAX({qc}), AVG(CAST({qc} AS DOUBLE)) "
                                f"FROM {full}"
                            )
                            r = cur.fetchone()
                            if r and r[0] is not None:
                                stats.min_value = r[0]
                                stats.max_value = r[1]
                                stats.avg_value = float(r[2]) if r[2] is not None else None
                        except Exception:
                            pass
                    elif col_type in ("date", "timestamp", "timestamp_ntz"):
                        try:
                            cur.execute(
                                f"SELECT CAST(MIN({qc}) AS STRING), CAST(MAX({qc}) AS STRING) "
                                f"FROM {full}"
                            )
                            r = cur.fetchone()
                            if r and r[0] is not None:
                                stats.min_value = r[0]
                                stats.max_value = r[1]
                        except Exception:
                            pass

                    if stats.is_categorical:
                        try:
                            cur.execute(
                                f"SELECT CAST({qc} AS STRING) AS val, COUNT(*) AS cnt "
                                f"FROM {full} WHERE {qc} IS NOT NULL "
                                f"GROUP BY {qc} ORDER BY cnt DESC LIMIT 20"
                            )
                            top_rows = cur.fetchall()
                            if top_rows:
                                stats.sample_values = [
                                    {"value": r[0], "count": int(r[1]),
                                     "pct": round(int(r[1]) / total_rows * 100, 1) if total_rows > 0 else 0}
                                    for r in top_rows
                                ]
                        except Exception:
                            pass

                    stats_result[col_name] = stats

                return stats_result
            finally:
                cur.close()

        return await self._run(_stats)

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

    # ──────────────

    def enforce_read_only(self, query: str) -> None:
        """ANSI + Databricks/Spark (MERGE INTO, INSERT OVERWRITE,
        OPTIMIZE, VACUUM, ANALYZE, COPY INTO, CREATE/DROP VOLUME, jobs)."""
        # Structural guard first: one parsed read statement, no write
        # or side-effecting function anywhere in the tree.
        raise_if_not_read_only(query)
        if is_destructive_sql(query, dialect="databricks"):
            raise ReadOnlyViolationError(READ_ONLY_ERROR_MSG)
        if _DBX_DESTRUCTIVE_REGEX.search(query):
            raise ReadOnlyViolationError(READ_ONLY_ERROR_MSG)

    async def introspect_scope(self) -> dict:
        """DBX-2: returns Unity Catalog catalogs (filters system + samples)."""
        await self.connect()
        databases: list[dict[str, Any]] = []
        try:
            rows = await self._execute_query("SHOW CATALOGS")
            for r in rows:
                cat = r[0] if isinstance(r, (list, tuple)) else r
                if cat in _DBX_SYSTEM_CATALOGS:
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

_DBX_SYSTEM_CATALOGS = frozenset({"system", "samples", "__databricks_internal"})

_DBX_DESTRUCTIVE_REGEX = _re.compile(
    r"(?:^|;)\s*(?:"
    r"MERGE\s+INTO|"
    r"INSERT\s+OVERWRITE|"
    r"OPTIMIZE\s+|VACUUM\s*|ANALYZE\s+|"
    r"COPY\s+INTO|"
    r"CREATE\s+(?:OR\s+REPLACE\s+)?(?:TABLE|VOLUME|FUNCTION|JOB)|"
    r"DROP\s+(?:VOLUME|JOB)|"
    r"GRANT\s+|REVOKE\s+|"
    r"CREATE\s+(?:USER|GROUP)|"
    r"RUN\s+JOB"
    r")",
    _re.IGNORECASE | _re.MULTILINE,
)


def _fmt(n: int) -> str:
    if not n:
        return "0 B"
    for u in ("B", "KB", "MB", "GB", "TB"):
        if n < 1024:
            return f"{n:.1f} {u}" if n != int(n) else f"{n} {u}"
        n /= 1024
    return f"{n:.1f} PB"
