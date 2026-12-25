"""
Oracle connector — wraps oracledb with datalic-db-core unified interface.


Enhanced with: oracle/mcp, danielmeppiel/oracle-mcp-server
"""

from __future__ import annotations

import logging
import inspect
import time
from typing import Any

import oracledb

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
from datalic_oracle.read_guard import enforce_oracle_read_only, raise_if_not_read_only
from datalic_db_core import BaseSQLColumnStatsMixin, BaseSQLCohortMixin

from datalic_db_core.read_only import (
    READ_ONLY_ERROR_MSG,
    ReadOnlyViolationError,
    is_destructive_sql,
)

from datalic_oracle.writeback import OracleWriteMixin

from datalic_oracle.access_policy import OracleAccessPolicyMixin
from datalic_oracle.prep import OraclePrepMixin
from datalic_oracle.prep_native import OraclePrepNativeMixin
from datalic_oracle.rowwrite import OracleRowWriteMixin
from datalic_oracle.vector_search import OracleVectorSearchMixin
from datalic_oracle.objects import (
    OracleObjectListMixin,
    OracleObjectDDLMixin,
    OracleObjectSearchMixin,
)


logger = logging.getLogger(__name__)


#: Opens an Oracle transaction in which every write fails with ORA-01456.
READ_ONLY_TRANSACTION_SQL = "SET TRANSACTION READ ONLY"


async def _maybe_await(value: Any) -> Any:
    """Await ``value`` when the driver returned a coroutine.

    ``oracledb``'s async pool hands out connections whose ``commit`` /
    ``rollback`` and cursor ``execute`` / ``fetchall`` are coroutines; plain
    (sync) connection objects return values directly.
    """
    if inspect.isawaitable(value):
        return await value
    return value


class OracleConnector(
    OracleWriteMixin,
    OraclePrepMixin,
    OraclePrepNativeMixin,
    OracleObjectListMixin,
    OracleObjectDDLMixin,
    OracleObjectSearchMixin,
    OracleRowWriteMixin,
    OracleAccessPolicyMixin,
    BaseSQLColumnStatsMixin,
    BaseSQLCohortMixin,
    OracleVectorSearchMixin,
):
    """Oracle Database connector with data dictionary views."""

    database_type = "oracle"

    def __init__(self, config: dict[str, Any]) -> None:
        self.config = config
        self._pool = None
        self._schema = (config.get("username") or config.get("user", "")).upper()

    async def connect(self) -> None:
        if self._pool is not None:
            return
        host = self.config.get("host", "localhost")
        port = self.config.get("port", 1521)
        service = self.config.get("service_name")
        sid = self.config.get("sid")
        user = self.config.get("username") or self.config.get("user", "")
        password = (self.config.get("password") or "").strip()

        if service:
            dsn = oracledb.makedsn(host, port, service_name=service)
        elif sid:
            dsn = oracledb.makedsn(host, port, sid=sid)
        else:
            dsn = oracledb.makedsn(host, port, service_name="XEPDB1")

        self._pool = oracledb.create_pool_async(
            user=user, password=password, dsn=dsn,
            min=self.config.get("min_pool_size", 2),
            max=self.config.get("max_pool_size", 10),
        )
        self._schema = user.upper()

    async def disconnect(self) -> None:
        if self._pool:
            await self._pool.close()
            self._pool = None

    async def test_connection(self) -> bool:
        try:
            if not self._pool:
                await self.connect()
            async with self._pool.acquire() as conn:
                with conn.cursor() as cur:
                    cur.execute("SELECT 1 FROM DUAL")
            return True
        except Exception:
            return False

    async def list_tables(self, schema: str | None = None) -> list[dict[str, str]]:
        """Return tables with their schema-qualified canonical form.

        Oracle uppercases unquoted identifiers internally; ANSI
        double-quotes preserve the case-as-stored form (which our query
        returns from ALL_TABLES / USER_TABLES). The qualified form
        ``"SCHEMA"."TABLE"`` round-trips through every SELECT / JOIN /
        DDL clause.

        The string is ready to drop verbatim into an `exec_oracle` call.
        """
        schema = (schema or self._schema).upper()
        async with self._pool.acquire() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT table_name FROM all_tables WHERE owner = :1 ORDER BY table_name",
                    [schema],
                )
                names = [r[0] for r in cur.fetchall()]
        return [
            {
                "name": n,
                "schema": schema,
                "fully_qualified": f'"{schema}"."{n}"',
            }
            for n in names
        ]

    async def describe_table(self, table: str, schema: str | None = None) -> SchemaResponse:
        schema = (schema or self._schema).upper()
        table = table.upper()
        validate_identifier(table, "table name")
        validate_identifier(schema, "schema name")
        async with self._pool.acquire() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT column_name, data_type, nullable, data_default, "
                    "data_length, data_precision, data_scale "
                    "FROM all_tab_columns WHERE owner = :1 AND table_name = :2 "
                    "ORDER BY column_id", [schema, table],
                )
                col_rows = cur.fetchall()
                cur.execute(
                    "SELECT column_name FROM all_cons_columns WHERE owner = :1 "
                    "AND table_name = :2 AND constraint_name IN "
                    "(SELECT constraint_name FROM all_constraints "
                    "WHERE owner = :1 AND table_name = :2 AND constraint_type = 'P')",
                    [schema, table],
                )
                pks = {r[0] for r in cur.fetchall()}
                cur.execute(
                    "SELECT num_rows FROM all_tables WHERE owner = :1 AND table_name = :2",
                    [schema, table],
                )
                count_row = cur.fetchone()

        columns = []
        for r in col_rows:
            native = r[1]
            if r[4] and r[1] in ("VARCHAR2", "CHAR", "NVARCHAR2"):
                native = f"{r[1]}({r[4]})"
            elif r[5] is not None and r[6] is not None:
                native = f"{r[1]}({r[5]},{r[6]})"
            columns.append(ColumnInfo(
                name=r[0], data_type=normalize_type(native), native_type=native,
                nullable=r[2] == "Y", primary_key=r[0] in pks,
                default_value=r[3],
            ))

        return SchemaResponse(
            name=table, database_type="oracle", columns=columns,
            row_count=count_row[0] if count_row else None,
        )

    async def execute_query(self, *args, **kwargs):
        """Legacy alias for :meth:`execute`, the db-core standard method name.

        Some callers use the older ``execute_query`` name; keep both so
        neither path breaks. Delegates verbatim — same args, same result.
        """
        return await self.execute(*args, **kwargs)

    async def execute(
        self, query: str | dict | list, max_rows: int = 1000, timeout_seconds: int | None = None,
        *, order_by: str | None = None, order_dir: str = "asc", offset: int = 0,
    ) -> QueryResponse:
        if not isinstance(query, str):
            raise ValueError("Oracle requires SQL query string")
        enforce_oracle_read_only(query)
        start = time.perf_counter()
        q = query

        direction = (order_dir or "asc").lower()
        if direction not in ("asc", "desc"):
            raise ValueError(
                f"unknown sort direction: {order_dir!r} (expected 'asc' or 'desc')"
            )

        if order_by or offset:
            # Sort/page request: wrap the query and page with Oracle's
            # OFFSET … FETCH (12c+). Oracle's FETCH NEXT needs an OFFSET
            # anchor, so always emit OFFSET (defaults to 0) in this branch.
            clauses = ""
            if order_by:
                validate_identifier(order_by, "order_by column")
                clauses += f" ORDER BY {quote_identifier(order_by)} {direction.upper()}"
            if max_rows:
                clauses += f" OFFSET {int(offset)} ROWS FETCH NEXT {int(max_rows) + 1} ROWS ONLY"
            else:
                clauses += f" OFFSET {int(offset)} ROWS"
            q = f"SELECT * FROM ({query}){clauses}"
        elif max_rows and "FETCH" not in query.upper() and "ROWNUM" not in query.upper():
            q = f"SELECT * FROM ({query}) WHERE ROWNUM <= {max_rows + 1}"

        async with self._pool.acquire() as conn:
            # Defence in depth behind the parser guard: run the read inside
            # an Oracle READ ONLY transaction, so the database itself refuses
            # any write the guard missed (ORA-01456). SET TRANSACTION must be
            # the first statement of a transaction, so end whatever the
            # pooled connection had open first, and end ours afterwards.
            await _maybe_await(conn.rollback())
            try:
                with conn.cursor() as cur:
                    await _maybe_await(cur.execute(READ_ONLY_TRANSACTION_SQL))
                    await _maybe_await(cur.execute(q))
                    rows = await _maybe_await(cur.fetchall())
                    columns = [d[0] for d in cur.description] if cur.description else []
            finally:
                await _maybe_await(conn.rollback())

        elapsed = int((time.perf_counter() - start) * 1000)
        truncated = max_rows and len(rows) > max_rows
        if truncated:
            rows = rows[:max_rows]

        data = [dict(zip(columns, r)) for r in rows] if columns else []
        return QueryResponse(
            columns=columns, rows=data, row_count=len(data),
            execution_time_ms=elapsed, database_type="oracle",
            query=query, truncated=bool(truncated),
        )

    async def get_version(self) -> str:
        async with self._pool.acquire() as conn:
            return f"Oracle {conn.version}"

    async def get_database_stats(self) -> DatabaseStats:
        version = await self.get_version()
        tables = await self.list_tables()
        async with self._pool.acquire() as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT SUM(bytes) FROM dba_segments WHERE owner = :1", [self._schema])
                size_row = cur.fetchone()
                cur.execute("SELECT COUNT(*) FROM v$session WHERE status = 'ACTIVE'")
                conn_row = cur.fetchone()

        size_bytes = int(size_row[0]) if size_row and size_row[0] else 0
        return DatabaseStats(
            database_name=self._schema, database_type="oracle", version=version,
            total_size=_fmt(size_bytes), total_size_bytes=size_bytes,
            table_count=len(tables),
            active_connections=conn_row[0] if conn_row else None,
        )

    async def explain(self, query: str | dict | list, analyze: bool = False) -> ExplainResult:
        if not isinstance(query, str):
            raise ValueError("EXPLAIN requires SQL string")
        enforce_oracle_read_only(query)
        async with self._pool.acquire() as conn:
            with conn.cursor() as cur:
                cur.execute(f"EXPLAIN PLAN FOR {query}")
                cur.execute("SELECT * FROM TABLE(DBMS_XPLAN.DISPLAY())")
                rows = cur.fetchall()

        text = "\n".join(r[0] for r in rows) if rows else ""
        return ExplainResult(plan_text=text)

    async def get_indexes(self, table: str, schema: str | None = None) -> list[IndexInfo]:
        schema = (schema or self._schema).upper()
        table = table.upper()
        validate_identifier(table, "table name")
        async with self._pool.acquire() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT i.index_name, i.uniqueness, i.index_type, "
                    "LISTAGG(c.column_name, ', ') WITHIN GROUP (ORDER BY c.column_position) AS cols "
                    "FROM all_indexes i JOIN all_ind_columns c "
                    "ON i.index_name = c.index_name AND i.owner = c.index_owner "
                    "WHERE i.table_owner = :1 AND i.table_name = :2 "
                    "GROUP BY i.index_name, i.uniqueness, i.index_type",
                    [schema, table],
                )
                rows = cur.fetchall()

        return [
            IndexInfo(
                name=r[0], table=table, columns=r[3].split(", ") if r[3] else [],
                index_type=r[2].lower(), unique=r[1] == "UNIQUE",
            )
            for r in rows
        ]

    async def get_table_stats(self, table: str, schema: str | None = None) -> TableStats:
        schema = (schema or self._schema).upper()
        table = table.upper()
        validate_identifier(table, "table name")
        async with self._pool.acquire() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT num_rows, blocks, avg_row_len, last_analyzed "
                    "FROM all_tables WHERE owner = :1 AND table_name = :2",
                    [schema, table],
                )
                r = cur.fetchone()

        if not r:
            return TableStats(name=table)
        size = (r[1] or 0) * 8192  # blocks * 8KB
        return TableStats(
            name=table, row_count=r[0],
            total_size=_fmt(size), total_size_bytes=size,
            last_modified=str(r[3]) if r[3] else None,
            extra={"avg_row_len": r[2], "blocks": r[1]},
        )

    async def get_ddl(self, table: str, schema: str | None = None) -> str:
        schema = (schema or self._schema).upper()
        table = table.upper()
        validate_identifier(table, "table name")
        async with self._pool.acquire() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT DBMS_METADATA.GET_DDL('TABLE', :1, :2) FROM DUAL",
                    [table, schema],
                )
                r = cur.fetchone()
                return str(r[0]) if r else ""

    async def sample(self, table: str, limit: int = 5) -> QueryResponse:
        validate_identifier(table, "table name")
        return await self.execute(
            f"SELECT * FROM {quote_identifier(self._schema)}.{quote_identifier(table)} FETCH FIRST {int(limit)} ROWS ONLY",
            max_rows=limit,
        )

    async def read_rows(
        self, table: str, limit: int, offset: int = 0,
        *, order_by: str | None = None, order_dir: str = "asc",
    ) -> QueryResponse:
        """Deterministic offset read (datalic_db_core.SupportsRowRead).

        Oracle pages with ``OFFSET m ROWS FETCH NEXT n ROWS ONLY`` (12c+), so
        the preview grid can page through the whole table instead of re-showing
        the first page. An optional ``order_by`` sorts the grid; the ORDER BY
        clause comes before the row-limiting OFFSET/FETCH.
        """
        validate_identifier(table, "table name")
        order_clause = ""
        if order_by:
            validate_identifier(order_by, "order_by column")
            direction = (order_dir or "asc").lower()
            if direction not in ("asc", "desc"):
                raise ValueError(
                    f"unknown sort direction: {order_dir!r} (expected 'asc' or 'desc')"
                )
            order_clause = f" ORDER BY {quote_identifier(order_by)} {direction.upper()}"
        return await self.execute(
            f"SELECT * FROM {quote_identifier(self._schema)}.{quote_identifier(table)}"
            f"{order_clause} "
            f"OFFSET {int(offset)} ROWS FETCH NEXT {int(limit)} ROWS ONLY",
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
        async with self._pool.acquire() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    f"SELECT COUNT(*) FROM {quote_identifier(s)}.{quote_identifier(table)}"
                )
                row = cur.fetchone()
        return int(row[0]) if row else 0

    async def count_query(self, query: str | dict | list) -> int:
        """Exact row count of an arbitrary query result (datalic_db_core.SupportsQueryCount).

        Wraps the caller's query as a subquery so an explicit LIMIT inside it is
        honored — the count reflects the rows the query would actually return.

        Oracle dialect notes:
        - Oracle rejects ``AS`` for a derived-table alias, so the wrap uses
          ``(...) _c`` with no ``AS`` keyword — matching the alias style used by
          ``execute``'s sort/page wrapping (``SELECT * FROM (<q>)<clauses>``).
        - Trailing semicolons are stripped before wrapping because Oracle rejects
          a trailing ``;`` in a programmatic statement submitted via oracledb.
        - Read-only enforcement mirrors ``execute``: calls ``self.enforce_read_only``
          which adds Oracle-specific checks (PL/SQL blocks, DBMS_* packages, etc.)
          on top of the ANSI baseline.
        """
        if not isinstance(query, str):
            raise ValueError("Oracle requires SQL query string")
        self.enforce_read_only(query)
        inner = query.rstrip("; \n\t")
        async with self._pool.acquire() as conn:
            with conn.cursor() as cur:
                cur.execute(f"SELECT COUNT(*) FROM ({inner}) _c")
                row = cur.fetchone()
        return int(row[0]) if row else 0

    # =========================================================================
    # BaseSQLColumnStatsMixin plumbing (for analyze_column)
    # =========================================================================
    #
    # The mixin's analyze_column composes the rich single-column envelope
    # the agent's tool layer expects. Oracle uses double-quote identifier
    # quoting (the mixin default), so no _quote override is needed —
    # the only required hook is _execute_stats_query.

    async def _execute_stats_query(
        self, query: str, params: list | None = None
    ) -> list[dict[str, Any]]:
        """Run a stats query via the connection pool; return list[dict]."""
        if self._pool is None:
            await self.connect()
        async with self._pool.acquire() as conn:
            with conn.cursor() as cur:
                if params:
                    cur.execute(query, params)
                else:
                    cur.execute(query)
                rows = cur.fetchall()
                cols = [d[0] for d in cur.description] if cur.description else []
        return [dict(zip(cols, r)) for r in rows]

    # --- Column Stats (Semantic Layer) ---

    async def get_column_stats(
        self, table: str, schema: str | None = None
    ) -> dict[str, ColumnStats]:
        """Get per-column statistics for Oracle using ALL_TAB_COLUMNS."""
        schema = (schema or self._schema).upper()
        table = table.upper()
        validate_identifier(table, "table name")
        validate_identifier(schema, "schema name")

        result: dict[str, ColumnStats] = {}
        qt = f'"{schema}"."{table}"'

        async with self._pool.acquire() as conn:
            with conn.cursor() as cur:
                # Total rows
                cur.execute(f"SELECT COUNT(*) FROM {qt}")
                total_rows = cur.fetchone()[0] or 0

                # Column list from ALL_TAB_COLUMNS
                cur.execute(
                    "SELECT column_name, data_type FROM all_tab_columns "
                    "WHERE owner = :1 AND table_name = :2 ORDER BY column_id",
                    [schema, table],
                )
                col_rows = cur.fetchall()

                for col_row in col_rows:
                    col_name = col_row[0]
                    col_type = col_row[1].lower()
                    qc = f'"{col_name}"'
                    stats = ColumnStats(total_count=total_rows)

                    try:
                        cur.execute(
                            f"SELECT COUNT(DISTINCT {qc}), "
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

                    # Numeric min/max/avg
                    if col_type in ("number", "float", "binary_float", "binary_double",
                                    "integer", "smallint", "decimal", "numeric", "real"):
                        try:
                            cur.execute(
                                f"SELECT MIN({qc}), MAX({qc}), AVG(CAST({qc} AS NUMBER)) "
                                f"FROM {qt}"
                            )
                            r = cur.fetchone()
                            if r and r[0] is not None:
                                stats.min_value = r[0]
                                stats.max_value = r[1]
                                stats.avg_value = float(r[2]) if r[2] is not None else None
                        except Exception:
                            pass
                    elif col_type in ("date", "timestamp", "timestamp(6)"):
                        try:
                            cur.execute(
                                f"SELECT TO_CHAR(MIN({qc}), 'YYYY-MM-DD HH24:MI:SS'), "
                                f"TO_CHAR(MAX({qc}), 'YYYY-MM-DD HH24:MI:SS') FROM {qt}"
                            )
                            r = cur.fetchone()
                            if r and r[0] is not None:
                                stats.min_value = r[0]
                                stats.max_value = r[1]
                        except Exception:
                            pass

                    # Top values for categorical
                    if stats.is_categorical:
                        try:
                            cur.execute(
                                f"SELECT * FROM ("
                                f"SELECT CAST({qc} AS VARCHAR2(200)) AS val, COUNT(*) AS cnt "
                                f"FROM {qt} WHERE {qc} IS NOT NULL "
                                f"GROUP BY {qc} ORDER BY cnt DESC"
                                f") WHERE ROWNUM <= 20"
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
        """ANSI + Oracle (PL/SQL blocks, EXEC, MERGE, COMMIT/
        ROLLBACK, sequence NEXTVAL, dblinks, DBMS_* mutating packages).
        """
        # Structural guard first: one parsed read statement, no write
        # or side-effecting function anywhere in the tree.
        raise_if_not_read_only(query)
        if is_destructive_sql(query, dialect="oracle"):
            raise ReadOnlyViolationError(READ_ONLY_ERROR_MSG)
        if _ORACLE_DESTRUCTIVE_REGEX.search(query):
            raise ReadOnlyViolationError(READ_ONLY_ERROR_MSG)
        if _ORACLE_DBLINK_REGEX.search(query):
            logger.warning(
                "Oracle database link (@dblink) detected — "
                "federation route ()."
            )

    async def introspect_scope(self) -> dict:
        """ORACLE-2: returns Oracle schemas (filters system/oracle_maintained)."""
        await self.connect()
        databases: list[dict[str, Any]] = []
        try:
            async with self._pool.acquire() as conn:
                async with conn.cursor() as cur:
                    await cur.execute(
                        "SELECT username FROM all_users "
                        "WHERE oracle_maintained = 'N' "
                        "ORDER BY username"
                    )
                    rows = await cur.fetchall()
                    for r in rows:
                        databases.append({
                            "name": r[0],
                            "schema_count": 1,  # schema == username in Oracle
                            "table_count": 0,
                        })
        except Exception as e:
            logger.warning("introspect_scope failed: %s", e, exc_info=True)
        return {"databases": databases, "objects": []}


import re as _re  # noqa: E402

_ORACLE_DESTRUCTIVE_REGEX = _re.compile(
    r"(?:^|;)\s*(?:"
    r"BEGIN\s+|"  # PL/SQL anonymous block — arbitrary effects
    r"DECLARE\s+|"  # PL/SQL declaration block
    r"EXEC(?:UTE)?\s+|"  # EXEC of any procedure
    r"MERGE\s+INTO|"
    r"COMMIT\b|ROLLBACK\b|SAVEPOINT\s+|"  # transaction control
    r"GRANT\s+|REVOKE\s+|"
    r"CREATE\s+(?:USER|ROLE|DATABASE\s+LINK)|"
    r"DROP\s+(?:USER|ROLE|DATABASE\s+LINK)|"
    r"DBMS_(?:SCHEDULER|FILE_TRANSFER|LOB|JOB|UTILITY)\."  # mutating DBMS pkgs
    r")",
    _re.IGNORECASE | _re.MULTILINE,
)
_ORACLE_DBLINK_REGEX = _re.compile(r"\w+@\w+", _re.IGNORECASE)


def _fmt(n: int) -> str:
    for u in ("B", "KB", "MB", "GB", "TB"):
        if n < 1024:
            return f"{n:.1f} {u}" if n != int(n) else f"{n} {u}"
        n /= 1024
    return f"{n:.1f} PB"
