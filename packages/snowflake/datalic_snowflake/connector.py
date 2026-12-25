"""
Snowflake connector — wraps snowflake-connector-python with datalic-db-core interface.

Uses ThreadPoolExecutor to wrap the synchronous Snowflake driver for async usage.
"""

from __future__ import annotations

import asyncio
import logging
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Any

import snowflake.connector

from datalic_db_core.row_cap import cap_rows
from datalic_db_core import (
    ColumnInfo,
    ColumnStats,
    DatabaseStats,
    ExplainResult,
    IndexInfo,
    QueryResponse,
    SchemaResponse,
    TableStats,
    classify_result_columns_sql,
    normalize_type,
)
from datalic_db_core.security import validate_identifier, quote_identifier
from datalic_snowflake.read_guard import enforce_snowflake_read_only, raise_if_not_read_only
from datalic_db_core import BaseSQLColumnStatsMixin, BaseSQLCohortMixin

from datalic_db_core.read_only import (
    READ_ONLY_ERROR_MSG,
    ReadOnlyViolationError,
    is_destructive_sql,
)

from datalic_snowflake.writeback import SnowflakeWriteMixin

from datalic_snowflake.access_policy import SnowflakeAccessPolicyMixin
from datalic_snowflake.prep import SnowflakePrepMixin
from datalic_snowflake.prep_native import SnowflakePrepNativeMixin
from datalic_snowflake.rowwrite import SnowflakeRowWriteMixin
from datalic_snowflake.vector_search import SnowflakeVectorSearchMixin
from datalic_snowflake.hybrid_search import SnowflakeHybridSearchMixin
from datalic_snowflake.objects import (
    SnowflakeObjectListMixin,
    SnowflakeObjectDDLMixin,
    SnowflakeObjectSearchMixin,
)


logger = logging.getLogger(__name__)

_executor = ThreadPoolExecutor(max_workers=4)


def load_private_key(value: str | bytes | None, passphrase: str | None = None) -> bytes | None:
    """Key-pair login: turn a PEM (or base64 of a PEM / DER) private key into the DER bytes the driver takes."""
    if not value:
        return None
    import base64
    import binascii

    from cryptography.hazmat.primitives import serialization

    raw = value.encode() if isinstance(value, str) else value
    raw = raw.strip()
    if not raw.startswith(b"-----BEGIN"):
        try:
            raw = base64.b64decode(raw, validate=False)
        except (binascii.Error, ValueError) as e:
            raise ValueError("private_key is neither PEM nor base64") from e
    pw = passphrase.encode() if passphrase else None
    if raw.lstrip().startswith(b"-----BEGIN"):
        key = serialization.load_pem_private_key(raw.strip(), password=pw)
    else:
        key = serialization.load_der_private_key(raw, password=pw)
    return key.private_bytes(
        encoding=serialization.Encoding.DER,
        format=serialization.PrivateFormat.PKCS8,
        encryption_algorithm=serialization.NoEncryption(),
    )


def _run_sync(fn, *args, **kwargs):
    """Run a sync function in the thread pool executor."""
    loop = asyncio.get_event_loop()
    return loop.run_in_executor(_executor, lambda: fn(*args, **kwargs))


class SnowflakeConnector(
    SnowflakeWriteMixin,
    SnowflakeRowWriteMixin,
    SnowflakeAccessPolicyMixin,
    SnowflakeObjectListMixin,
    SnowflakeObjectDDLMixin,
    SnowflakeObjectSearchMixin,
    SnowflakePrepMixin,
    SnowflakePrepNativeMixin,
    BaseSQLColumnStatsMixin,
    BaseSQLCohortMixin,
    SnowflakeVectorSearchMixin,
    SnowflakeHybridSearchMixin,
):
    """
    Full-featured Snowflake connector.

    Implements: DatabaseConnector, SupportsExplain, SupportsIndexes,
    SupportsTableStats, SupportsDDL, SupportsSample
    """

    database_type = "snowflake"

    DEFAULT_TIMEOUT = 120.0

    def __init__(self, config: dict[str, Any]) -> None:
        self.config = config
        self._conn: snowflake.connector.SnowflakeConnection | None = None
        self._schema = config.get("schema", "PUBLIC")

    # --- Connection ---

    async def connect(self) -> None:
        if self._conn is not None:
            return

        def _connect():
            params = {
                "account": self.config.get("account", ""),
                "user": self.config.get("user") or self.config.get("username", ""),
                "database": self.config.get("database", ""),
                "schema": self._schema,
            }
            private_key = load_private_key(self.config.get("private_key"), self.config.get("private_key_passphrase"))
            if private_key is not None:
                params["private_key"] = private_key
            else:
                params["password"] = (self.config.get("password") or "").strip()
            if self.config.get("authenticator"):
                params["authenticator"] = self.config["authenticator"]
            if self.config.get("host"):
                params["host"] = self.config["host"]
            if self.config.get("port"):
                params["port"] = self.config["port"]
            if self.config.get("warehouse"):
                params["warehouse"] = self.config["warehouse"]
            if self.config.get("role"):
                params["role"] = self.config["role"]
            return snowflake.connector.connect(**params)

        self._conn = await _run_sync(_connect)

    async def disconnect(self) -> None:
        if self._conn:
            await _run_sync(self._conn.close)
            self._conn = None

    async def test_connection(self) -> bool:
        try:
            if not self._conn:
                await self.connect()

            def _test():
                cur = self._conn.cursor()
                try:
                    cur.execute("SELECT 1")
                    return True
                finally:
                    cur.close()

            return await _run_sync(_test)
        except Exception:
            return False

    # --- Schema ---

    async def list_tables(self, schema: str | None = None) -> list[dict[str, str]]:
        """Return tables with their schema-qualified canonical form.

        Snowflake supports cross-database queries via 3-part naming
        ``"DATABASE"."SCHEMA"."TABLE"``. When the connector tracks a
        database we use the 3-part form; otherwise we use the 2-part
        ``"SCHEMA"."TABLE"`` form. Either round-trips through every
        SELECT / JOIN / DDL.

        Snowflake uppercases unquoted identifiers internally, and our
        queries return them as-stored. Quoting preserves the
        case-sensitive form Snowflake actually uses.

        The string is ready to drop verbatim into an ``exec_snowflake``
        call.
        """
        schema = schema or self._schema
        database = getattr(self, "_database", None) or self.config.get("database")

        def _list():
            cur = self._conn.cursor()
            try:
                cur.execute(
                    "SELECT TABLE_NAME FROM INFORMATION_SCHEMA.TABLES "
                    "WHERE TABLE_SCHEMA = %s AND TABLE_TYPE IN ('BASE TABLE', 'VIEW') "
                    "ORDER BY TABLE_NAME",
                    (schema,),
                )
                return [r[0] for r in cur.fetchall()]
            finally:
                cur.close()

        names = await _run_sync(_list)
        if database:
            return [
                {
                    "name": n,
                    "schema": schema,
                    "fully_qualified": f'"{database}"."{schema}"."{n}"',
                }
                for n in names
            ]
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

        def _describe():
            cur = self._conn.cursor()
            try:
                cur.execute(
                    "SELECT COLUMN_NAME, DATA_TYPE, IS_NULLABLE, COLUMN_DEFAULT, "
                    "CHARACTER_MAXIMUM_LENGTH, NUMERIC_PRECISION, NUMERIC_SCALE, "
                    "COMMENT "
                    "FROM INFORMATION_SCHEMA.COLUMNS "
                    "WHERE TABLE_SCHEMA = %s AND TABLE_NAME = %s "
                    "ORDER BY ORDINAL_POSITION",
                    (schema, table),
                )
                col_rows = cur.fetchall()

                cur.execute(
                    "SELECT ROW_COUNT FROM INFORMATION_SCHEMA.TABLES "
                    "WHERE TABLE_SCHEMA = %s AND TABLE_NAME = %s",
                    (schema, table),
                )
                count_row = cur.fetchone()
                return col_rows, count_row
            finally:
                cur.close()

        col_rows, count_row = await _run_sync(_describe)

        columns = []
        for r in col_rows:
            native = r[1]
            if r[4]:
                native = f"{native}({r[4]})"
            elif r[5] and r[6]:
                native = f"{native}({r[5]},{r[6]})"
            columns.append(ColumnInfo(
                name=r[0],
                data_type=normalize_type(native),
                native_type=native,
                nullable=r[2] == "YES",
                default_value=r[3],
                description=r[7] or None,
            ))

        return SchemaResponse(
            name=table,
            database_type="snowflake",
            columns=columns,
            row_count=int(count_row[0]) if count_row and count_row[0] else None,
        )

    # --- Query ---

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
            raise ValueError("Snowflake requires SQL query string")
        enforce_snowflake_read_only(query)

        direction = (order_dir or "asc").lower()
        if direction not in ("asc", "desc"):
            raise ValueError(
                f"unknown sort direction: {order_dir!r} (expected 'asc' or 'desc')"
            )

        start = time.perf_counter()
        q = query
        q_upper = query.upper().strip()
        # Grid-driven sort/paging: subquery-wrap so a trailing ORDER BY / LIMIT /
        # OFFSET attaches cleanly. Snowflake uses ANSI double-quote quoting and
        # `LIMIT n OFFSET m` — that dialect detail stays here, not in the
        # cross-dialect router. With no sort/offset the default path is
        # unchanged (a bare LIMIT wrap when the user gave none).
        if order_by or offset:
            clauses = ""
            if order_by:
                validate_identifier(order_by, "order_by column")
                clauses += f" ORDER BY {quote_identifier(order_by)} {direction.upper()}"
            if max_rows:
                clauses += f" LIMIT {int(max_rows) + 1}"
            if offset:
                clauses += f" OFFSET {int(offset)}"
            q = f"SELECT * FROM ({query}) AS _q{clauses}"
        elif max_rows and "LIMIT" not in q_upper:
            q = cap_rows(query, max_rows + 1, "snowflake")

        def _execute():
            cur = self._conn.cursor()
            try:
                if timeout_seconds:
                    cur.execute(
                        f"ALTER SESSION SET STATEMENT_TIMEOUT_IN_SECONDS = {int(timeout_seconds)}"
                    )
                cur.execute(q)
                rows = cur.fetchall()
                columns = [desc[0] for desc in cur.description] if cur.description else []
                return rows, columns
            finally:
                cur.close()

        rows, columns = await _run_sync(_execute)
        elapsed = int((time.perf_counter() - start) * 1000)

        truncated = max_rows and len(rows) > max_rows
        if truncated:
            rows = rows[:max_rows]

        data = [dict(zip(columns, r)) for r in rows] if columns else []
        return QueryResponse(
            columns=columns,
            rows=data,
            row_count=len(data),
            execution_time_ms=elapsed,
            database_type="snowflake",
            query=query,
            truncated=bool(truncated),
        )

    # --- Metadata ---

    async def get_version(self) -> str:
        def _version():
            cur = self._conn.cursor()
            try:
                cur.execute("SELECT CURRENT_VERSION()")
                r = cur.fetchone()
                return r[0] if r else "Unknown"
            finally:
                cur.close()

        return await _run_sync(_version)

    async def get_database_stats(self) -> DatabaseStats:
        def _stats():
            cur = self._conn.cursor()
            try:
                cur.execute(
                    "SELECT CURRENT_DATABASE(), CURRENT_WAREHOUSE(), "
                    "CURRENT_ROLE(), CURRENT_VERSION()"
                )
                info = cur.fetchone()
                cur.execute(
                    "SELECT COUNT(*) FROM INFORMATION_SCHEMA.TABLES "
                    "WHERE TABLE_SCHEMA != 'INFORMATION_SCHEMA'"
                )
                table_count = cur.fetchone()[0]
                return info, table_count
            finally:
                cur.close()

        info, table_count = await _run_sync(_stats)

        return DatabaseStats(
            database_name=info[0] or "",
            database_type="snowflake",
            version=info[3] or "",
            table_count=table_count or 0,
            extra={
                "warehouse": info[1],
                "role": info[2],
            },
        )

    # --- EXPLAIN ---

    async def explain(
        self, query: str | dict | list, analyze: bool = False,
    ) -> ExplainResult:
        if not isinstance(query, str):
            raise ValueError("EXPLAIN requires SQL string")
        enforce_snowflake_read_only(query)

        def _explain():
            cur = self._conn.cursor()
            try:
                cur.execute(f"EXPLAIN USING TABULAR {query}")
                rows = cur.fetchall()
                columns = [desc[0] for desc in cur.description] if cur.description else []
                return rows, columns
            finally:
                cur.close()

        rows, columns = await _run_sync(_explain)
        lines = []
        if columns:
            lines.append("\t".join(columns))
        for r in rows:
            lines.append("\t".join(str(v) for v in r))
        plan_text = "\n".join(lines)

        return ExplainResult(plan_text=plan_text)

    # --- Indexes ---

    async def get_indexes(self, table: str, schema: str | None = None) -> list[IndexInfo]:
        """Snowflake does not support traditional indexes. Returns empty list."""
        return []

    # --- Table stats ---

    async def get_table_stats(self, table: str, schema: str | None = None) -> TableStats:
        schema = schema or self._schema
        validate_identifier(table, "table name")
        validate_identifier(schema, "schema name")

        def _stats():
            cur = self._conn.cursor()
            try:
                cur.execute(f"SHOW TABLES LIKE '{table}' IN SCHEMA {quote_identifier(schema)}")
                rows = cur.fetchall()
                columns = [desc[0] for desc in cur.description] if cur.description else []
                if rows:
                    return dict(zip(columns, rows[0]))
                return None
            finally:
                cur.close()

        row = await _run_sync(_stats)
        if not row:
            return TableStats(name=table)

        row_count = row.get("rows")
        size_bytes = row.get("bytes")
        return TableStats(
            name=table,
            row_count=int(row_count) if row_count is not None else None,
            total_size=_format_bytes(int(size_bytes)) if size_bytes else None,
            total_size_bytes=int(size_bytes) if size_bytes else None,
        )

    # --- DDL ---

    async def get_ddl(self, table: str, schema: str | None = None) -> str:
        schema = schema or self._schema
        validate_identifier(table, "table name")
        validate_identifier(schema, "schema name")

        def _ddl():
            cur = self._conn.cursor()
            try:
                cur.execute(f"SELECT GET_DDL('TABLE', '{schema}.{table}')")
                r = cur.fetchone()
                return r[0] if r else ""
            finally:
                cur.close()

        return await _run_sync(_ddl)

    # --- Sample ---

    async def sample(self, table: str, limit: int = 5) -> QueryResponse:
        validate_identifier(table, "table name")
        return await self.execute(
            f"SELECT * FROM {quote_identifier(self._schema)}.{quote_identifier(table)} LIMIT {int(limit)}",
            max_rows=limit,
        )

    async def read_rows(
        self, table: str, limit: int, offset: int = 0,
        order_by: str | None = None, order_dir: str = "asc",
    ) -> QueryResponse:
        """Deterministic offset read (datalic_db_core.SupportsRowRead).

        sample() with OFFSET so the data-preview grid can page through the whole
        table instead of re-showing the first page. An optional ``ORDER BY``
        (column quoted in Snowflake's ANSI double-quote dialect) lets the grid
        sort.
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
            f"SELECT * FROM {quote_identifier(self._schema)}.{quote_identifier(table)}"
            f"{order} LIMIT {int(limit)} OFFSET {int(offset)}",
            max_rows=limit,
        )

    async def count_rows(self, table: str, schema: str | None = None) -> int:
        """Exact row count (datalic_db_core.SupportsRowCount).

        Pairs with read_rows so the browse grid can show the full total via an
        exact ``COUNT(*)`` over the schema-qualified table.
        """
        validate_identifier(table, "table name")
        s = schema or self._schema
        validate_identifier(s, "schema name")

        def _count():
            cur = self._conn.cursor()
            try:
                cur.execute(
                    f"SELECT COUNT(*) FROM {quote_identifier(s)}.{quote_identifier(table)}"
                )
                row = cur.fetchone()
                return int(row[0]) if row else 0
            finally:
                cur.close()

        return await _run_sync(_count)

    async def count_query(self, query: str | dict | list) -> int:
        """Exact row count of an arbitrary query result (SupportsQueryCount).

        Lets the Console result footer show an exact total instead of "50+
        rows". The count wraps the user's query as a derived-table subquery —
        ``SELECT COUNT(*) FROM (<q>) AS _c`` — so an explicit LIMIT in the
        query is honored: the reported total reflects the rows the query
        actually returns. The subquery composition and Snowflake ANSI
        double-quote quoting live here, not in the cross-dialect caller.
        """
        if not isinstance(query, str):
            raise ValueError("Snowflake requires SQL query string")
        self.enforce_read_only(query)
        inner = query.rstrip("; \n\t")

        def _count():
            cur = self._conn.cursor()
            try:
                cur.execute(f"SELECT COUNT(*) FROM ({inner}) AS _c")
                row = cur.fetchone()
                return int(row[0]) if row else 0
            finally:
                cur.close()

        return await _run_sync(_count)

    # --- Column Stats (Semantic Layer) ---

    async def get_column_stats(
        self, table: str, schema: str | None = None
    ) -> dict[str, ColumnStats]:
        """Get per-column statistics for Snowflake using APPROX_COUNT_DISTINCT."""
        schema = schema or self._schema
        validate_identifier(table, "table name")
        validate_identifier(schema, "schema name")

        result: dict[str, ColumnStats] = {}
        qt = f'"{schema}"."{table}"'

        def _stats():
            cur = self._conn.cursor()
            try:
                cur.execute(f"SELECT COUNT(*) FROM {qt}")
                total_rows = cur.fetchone()[0] or 0

                cur.execute(
                    "SELECT COLUMN_NAME, DATA_TYPE FROM INFORMATION_SCHEMA.COLUMNS "
                    "WHERE TABLE_SCHEMA = %s AND TABLE_NAME = %s "
                    "ORDER BY ORDINAL_POSITION",
                    (schema, table),
                )
                col_rows = cur.fetchall()

                stats_result = {}
                for col_row in col_rows:
                    col_name = col_row[0]
                    col_type = col_row[1].lower()
                    qc = f'"{col_name}"'
                    stats = ColumnStats(total_count=total_rows)

                    try:
                        cur.execute(
                            f"SELECT APPROX_COUNT_DISTINCT({qc}), "
                            f"SUM(CASE WHEN {qc} IS NULL THEN 1 ELSE 0 END) "
                            f"FROM {qt}"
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

                    if col_type in ("number", "float", "float4", "float8",
                                    "int", "integer", "bigint", "smallint",
                                    "decimal", "numeric", "double", "real"):
                        try:
                            cur.execute(
                                f"SELECT MIN({qc}), MAX({qc}), AVG({qc}::FLOAT) "
                                f"FROM {qt}"
                            )
                            r = cur.fetchone()
                            if r and r[0] is not None:
                                stats.min_value = r[0]
                                stats.max_value = r[1]
                                stats.avg_value = float(r[2]) if r[2] is not None else None
                        except Exception:
                            pass
                    elif col_type in ("date", "timestamp_ltz", "timestamp_ntz",
                                      "timestamp_tz", "datetime", "timestamp"):
                        try:
                            cur.execute(
                                f"SELECT MIN({qc})::VARCHAR, MAX({qc})::VARCHAR FROM {qt}"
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
                                f"SELECT {qc}::VARCHAR AS val, COUNT(*) AS cnt "
                                f"FROM {qt} WHERE {qc} IS NOT NULL "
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

        return await _run_sync(_stats)

    # --- Extra: warehouse info ---

    async def get_warehouse_info(self) -> dict:
        def _info():
            cur = self._conn.cursor()
            try:
                cur.execute("SHOW WAREHOUSES")
                rows = cur.fetchall()
                columns = [desc[0] for desc in cur.description] if cur.description else []
                return [dict(zip(columns, r)) for r in rows]
            finally:
                cur.close()

        warehouses = await _run_sync(_info)
        return {"warehouses": warehouses}

    # ------------------------------------------------------------------
    # BaseSQLColumnStatsMixin plumbing (for analyze_column)
    # ------------------------------------------------------------------
    #
    # Snowflake dialect specifics vs. the mixin defaults:
    #   _quote              → default "double-quote" works (Snowflake's
    #                         standard identifier quote). Unquoted
    #                         identifiers are auto-uppercased by
    #                         Snowflake, which is a foot-gun; quoting
    #                         preserves case from self._schema and
    #                         user-supplied table/column names.
    #   _stddev_expression  → default STDDEV(col) works (alias for
    #                         STDDEV_SAMP in Snowflake)
    #   _avg_expression     → AVG(col). Snowflake handles DECIMAL /
    #                         NUMBER natively; no CAST needed.
    #   _get_schema         → self._schema (already matches mixin's
    #                         getattr fallback)

    def _avg_expression(self, col: str) -> str:
        return f"AVG({col})"

    async def _execute_stats_query(
        self, query: str, params: list | None = None
    ) -> list[dict[str, Any]]:
        """Execute a stats query via the Snowflake sync driver, async-wrapped."""
        if self._conn is None:
            await self.connect()

        def _run_query() -> list[dict[str, Any]]:
            cur = self._conn.cursor()
            try:
                if params:
                    cur.execute(query, list(params))
                else:
                    cur.execute(query)
                rows = cur.fetchall()
                columns = (
                    [desc[0] for desc in cur.description]
                    if cur.description else []
                )
                # Snowflake returns column names in uppercase for unquoted
                # SELECT aliases. The mixin's analyze_column uses explicit
                # lowercase aliases (AS row_count, AS non_null_count, etc.),
                # but some drivers still uppercase them. Normalise to match.
                return [
                    {k.lower(): v for k, v in zip(columns, r)}
                    for r in rows
                ]
            finally:
                cur.close()

        return await _run_sync(_run_query)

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
        """Block destructive Snowflake SQL on read-only.

        Layers: ANSI keywords + Snowflake-specific (MERGE INTO, COPY
        INTO, PUT, REMOVE, stage/warehouse/role DDL, UNDROP, CALL).
        """
        # Structural guard first: one parsed read statement, no write
        # or side-effecting function anywhere in the tree.
        raise_if_not_read_only(query)
        if is_destructive_sql(query, dialect="snowflake"):
            raise ReadOnlyViolationError(READ_ONLY_ERROR_MSG)
        if _SF_DESTRUCTIVE_REGEX.search(query):
            raise ReadOnlyViolationError(READ_ONLY_ERROR_MSG)

    async def introspect_scope(self) -> dict:
        """SF-2: returns Snowflake DBs (excluding SNOWFLAKE/SAMPLE_DATA)
        with schema_count + table_count.
        """
        await self.connect()
        databases: list[dict[str, Any]] = []
        objects: list[dict[str, Any]] = []
        rows = await _run_sync(self._cursor.execute, "SHOW DATABASES")
        all_dbs = await _run_sync(self._cursor.fetchall)
        for row in all_dbs:
            db_name = row[1] if len(row) > 1 else row[0]
            if db_name.upper() in _SF_SYSTEM_DBS:
                continue
            try:
                await _run_sync(
                    self._cursor.execute,
                    f"SELECT COUNT(*) FROM {quote_identifier(db_name)}.INFORMATION_SCHEMA.SCHEMATA "
                    f"WHERE SCHEMA_NAME NOT IN ('INFORMATION_SCHEMA')",
                )
                schema_count = (await _run_sync(self._cursor.fetchone))[0]
                await _run_sync(
                    self._cursor.execute,
                    f"SELECT COUNT(*) FROM {quote_identifier(db_name)}.INFORMATION_SCHEMA.TABLES "
                    f"WHERE TABLE_SCHEMA NOT IN ('INFORMATION_SCHEMA') AND TABLE_TYPE='BASE TABLE'",
                )
                table_count = (await _run_sync(self._cursor.fetchone))[0]
            except Exception as e:
                logger.warning(
                    "introspect_scope failed for %r: %s", db_name, e, exc_info=True,
                )
                schema_count = 0
                table_count = 0
            databases.append({
                "name": db_name,
                "schema_count": schema_count,
                "table_count": table_count,
            })
        return {"databases": databases, "objects": objects}


# ── SF-1: dialect-specific destructive surface ──────────────────────
import re as _re  # noqa: E402

_SF_SYSTEM_DBS = frozenset({"SNOWFLAKE", "SNOWFLAKE_SAMPLE_DATA"})

_SF_DESTRUCTIVE_REGEX = _re.compile(
    r"(?:^|;)\s*(?:"
    r"MERGE\s+INTO|"
    r"COPY\s+INTO|"
    r"PUT\s+|"
    r"REMOVE\s+|"
    r"UNDROP\s+|"
    r"CREATE\s+(?:OR\s+REPLACE\s+)?(?:STAGE|WAREHOUSE|ROLE|STREAM|TASK|PIPE|FUNCTION|PROCEDURE)|"
    r"ALTER\s+(?:STAGE|WAREHOUSE|ROLE|STREAM|TASK|PIPE)|"
    r"DROP\s+(?:STAGE|WAREHOUSE|ROLE|STREAM|TASK|PIPE)|"
    r"SUSPEND\s+WAREHOUSE|"
    r"RESUME\s+WAREHOUSE|"
    r"CALL\s+"
    r")",
    _re.IGNORECASE | _re.MULTILINE,
)


def _format_bytes(n: int) -> str:
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if n < 1024:
            return f"{n:.1f} {unit}" if n != int(n) else f"{n} {unit}"
        n /= 1024
    return f"{n:.1f} PB"
