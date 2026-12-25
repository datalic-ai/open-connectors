"""
SQL Server connector — wraps aioodbc with datalic-db-core unified interface.

Uses ODBC Driver 18 for SQL Server by default.
"""

from __future__ import annotations

import logging
import re
import time
from typing import Any

from datalic_db_core import (
    AccessDenied,
    ColumnInfo,
    ColumnStats,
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
    validate_subject,
)
from datalic_db_core.security import validate_identifier, quote_identifier
from datalic_sqlserver.read_guard import enforce_mssql_read_only, raise_if_not_read_only
from datalic_db_core import BaseSQLColumnStatsMixin, BaseSQLCohortMixin

from datalic_db_core.read_only import (
    READ_ONLY_ERROR_MSG,
    ReadOnlyViolationError,
    is_destructive_sql,
)

from datalic_sqlserver.writeback import SqlServerWriteMixin
from datalic_sqlserver.rowwrite import SqlserverRowWriteMixin

from datalic_sqlserver.access_policy import SqlServerAccessPolicyMixin
from datalic_sqlserver.prep import SqlServerPrepMixin
from datalic_sqlserver.prep_native import SqlServerPrepNativeMixin
from datalic_sqlserver.objects import (
    SqlServerObjectListMixin,
    SqlServerObjectDDLMixin,
    SqlServerObjectSearchMixin,
)


logger = logging.getLogger(__name__)


# Strict shape for the SESSION_CONTEXT key execute_session_context sets: a
# plain identifier like ``tenant_id``. The key is validated, never
# quoted-and-trusted — anything outside this shape is refused (fail
# closed). It is still only ever sent to the server as a bound parameter
# of sp_set_session_context, never spliced into SQL.
_SESSION_CONTEXT_KEY_RE = re.compile(r"[A-Za-z_][A-Za-z0-9_]*\Z")


class SQLServerConnector(
    SqlServerWriteMixin,
    SqlserverRowWriteMixin,
    SqlServerPrepMixin,
    SqlServerPrepNativeMixin,
    BaseSQLColumnStatsMixin,
    BaseSQLCohortMixin,
    SqlServerObjectListMixin,
    SqlServerObjectDDLMixin,
    SqlServerObjectSearchMixin,
    SqlServerAccessPolicyMixin,
):
    """
    Full-featured SQL Server connector.

    Implements: DatabaseConnector, SupportsExplain, SupportsIndexes,
    SupportsTableStats, SupportsDDL, SupportsSlowQueries,
    SupportsRunningQueries, SupportsSample, SupportsObjectList,
    SupportsObjectDDL, SupportsObjectSearch, SupportsQueryCount
    """

    database_type = "sqlserver"

    DEFAULT_TIMEOUT = 120.0

    def __init__(self, config: dict[str, Any]) -> None:
        self.config = config
        self._pool = None  # aioodbc.Pool, lazy import
        self._schema = config.get("schema", "dbo")
        self._database = config.get("database", "")

    @staticmethod
    def _sanitize_conn_value(value: str, field_name: str) -> str:
        """Security fix (HIGH-16): sanitize connection string values to prevent injection."""
        import re
        s = str(value)
        # Block semicolons and braces that could inject extra DSN parameters
        if re.search(r'[;{}]', s):
            raise ValueError(
                f"Invalid character in {field_name}: semicolons and braces are not allowed"
            )
        return s

    def _build_connection_string(self) -> str:
        host = self._sanitize_conn_value(self.config.get("host", "localhost"), "host")
        port = self.config.get("port", 1433)
        database = self._sanitize_conn_value(self.config.get("database", ""), "database")
        user = self._sanitize_conn_value(
            self.config.get("user") or self.config.get("username", ""), "user"
        )
        password = (self.config.get("password") or "").strip()
        driver = self.config.get("driver", "ODBC Driver 18 for SQL Server")
        trust = self.config.get("trust_server_certificate", "no")

        return (
            f"DRIVER={{{driver}}};SERVER={host},{port};DATABASE={database};"
            f"UID={user};PWD={password};TrustServerCertificate={trust}"
        )

    # --- Connection ---

    async def connect(self) -> None:
        if self._pool is not None:
            return
        import aioodbc
        dsn = self._build_connection_string()
        self._pool = await aioodbc.create_pool(
            dsn=dsn,
            minsize=self.config.get("min_pool_size", 2),
            maxsize=self.config.get("max_pool_size", 10),
        )

    async def disconnect(self) -> None:
        if self._pool:
            self._pool.close()
            await self._pool.wait_closed()
            self._pool = None

    async def test_connection(self) -> bool:
        try:
            if not self._pool:
                await self.connect()
            async with self._pool.acquire() as conn:
                async with conn.cursor() as cur:
                    await cur.execute("SELECT 1")
            return True
        except Exception:
            return False

    # --- Schema ---

    async def list_tables(self, schema: str | None = None) -> list[dict[str, str]]:
        """Return tables with their schema-qualified canonical form.

        SQL Server's standard identifier quoting is ``[schema].[table]``
        (square brackets) — accepted everywhere regardless of
        ``QUOTED_IDENTIFIER`` setting. The qualified form round-trips
        through every SELECT / JOIN / DDL clause.

        Return-item shape:
            {"name": "<bare>", "schema": "<schema>",
             "fully_qualified": "[<schema>].[<bare>]"}

        The string is ready to drop verbatim into an ``exec_sqlserver``
        call.
        """
        schema = schema or self._schema
        async with self._pool.acquire() as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    "SELECT TABLE_NAME FROM INFORMATION_SCHEMA.TABLES "
                    "WHERE TABLE_SCHEMA = ? AND TABLE_TYPE IN ('BASE TABLE', 'VIEW') "
                    "ORDER BY TABLE_NAME",
                    schema,
                )
                rows = await cur.fetchall()
                names = [r[0] for r in rows]
        return [
            {
                "name": n,
                "schema": schema,
                "fully_qualified": f"[{schema}].[{n}]",
            }
            for n in names
        ]

    async def describe_table(self, table: str, schema: str | None = None) -> SchemaResponse:
        schema = schema or self._schema
        validate_identifier(table, "table name")
        validate_identifier(schema, "schema name")
        async with self._pool.acquire() as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    "SELECT c.COLUMN_NAME, c.DATA_TYPE, c.IS_NULLABLE, c.COLUMN_DEFAULT, "
                    "c.CHARACTER_MAXIMUM_LENGTH, c.NUMERIC_PRECISION, c.NUMERIC_SCALE "
                    "FROM INFORMATION_SCHEMA.COLUMNS c "
                    "WHERE c.TABLE_SCHEMA = ? AND c.TABLE_NAME = ? "
                    "ORDER BY c.ORDINAL_POSITION",
                    schema, table,
                )
                col_rows = await cur.fetchall()

                # Primary keys
                await cur.execute(
                    "SELECT COLUMN_NAME FROM INFORMATION_SCHEMA.KEY_COLUMN_USAGE kcu "
                    "JOIN INFORMATION_SCHEMA.TABLE_CONSTRAINTS tc "
                    "ON tc.CONSTRAINT_NAME = kcu.CONSTRAINT_NAME "
                    "AND tc.TABLE_SCHEMA = kcu.TABLE_SCHEMA "
                    "WHERE tc.CONSTRAINT_TYPE = 'PRIMARY KEY' "
                    "AND tc.TABLE_SCHEMA = ? AND tc.TABLE_NAME = ?",
                    schema, table,
                )
                pk_rows = await cur.fetchall()

                # Row count estimate
                await cur.execute(
                    "SELECT SUM(p.rows) FROM sys.partitions p "
                    "JOIN sys.tables t ON p.object_id = t.object_id "
                    "JOIN sys.schemas s ON t.schema_id = s.schema_id "
                    "WHERE s.name = ? AND t.name = ? AND p.index_id IN (0, 1)",
                    schema, table,
                )
                count_row = await cur.fetchone()

        pks = {r[0] for r in pk_rows}

        columns = []
        for r in col_rows:
            native = r[1]
            if r[4] and r[4] != -1:
                native = f"{native}({r[4]})"
            elif r[5] and r[6] is not None:
                native = f"{native}({r[5]},{r[6]})"
            columns.append(ColumnInfo(
                name=r[0],
                data_type=normalize_type(native),
                native_type=native,
                nullable=r[2] == "YES",
                primary_key=r[0] in pks,
                default_value=r[3],
            ))

        return SchemaResponse(
            name=table,
            database_type="sqlserver",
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
            raise ValueError("SQL Server requires SQL query string")
        enforce_mssql_read_only(query)

        direction = (order_dir or "asc").lower()
        if direction not in ("asc", "desc"):
            raise ValueError(
                f"unknown sort direction: {order_dir!r} (expected 'asc' or 'desc')"
            )

        start = time.perf_counter()
        q = query
        q_upper = query.upper().strip()
        if order_by or offset:
            # Grid-driven sort/page. SQL Server has no LIMIT — it pages with
            # OFFSET ... ROWS FETCH NEXT ... ROWS ONLY, and that clause REQUIRES
            # an ORDER BY. When the grid picks no sort column we emit the
            # standard stable no-op ``ORDER BY (SELECT NULL)`` so the FETCH is
            # legal. Bracket quoting and the OFFSET/FETCH spelling are SQL
            # Server-dialect and live here, not in the cross-dialect router
            #.
            if order_by:
                clauses = f" ORDER BY {quote_identifier(order_by, '[')} {direction.upper()}"
            else:
                clauses = " ORDER BY (SELECT NULL)"
            clauses += f" OFFSET {int(offset)} ROWS"
            if max_rows:
                clauses += f" FETCH NEXT {int(max_rows) + 1} ROWS ONLY"
            q = f"SELECT * FROM ({query}){clauses}"
        # SQL Server uses TOP instead of LIMIT
        elif max_rows and "TOP" not in q_upper and q_upper.startswith("SELECT"):
            q = q_upper.replace("SELECT", f"SELECT TOP {max_rows + 1}", 1)
            # Preserve original casing by rebuilding
            q = f"SELECT TOP {max_rows + 1} " + query.strip()[len("SELECT "):]

        async with self._pool.acquire() as conn:
            async with conn.cursor() as cur:
                await cur.execute(q)
                rows = await cur.fetchall()
                columns = [desc[0] for desc in cur.description] if cur.description else []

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
            database_type="sqlserver",
            query=query,
            truncated=bool(truncated),
        )

    async def execute_session_context(
        self,
        query: str,
        *,
        subject: str,
        context_key: str,
        max_rows: int = 1000,
    ) -> QueryResponse:
        """Run a read with tenancy delegated to the database's own Row-Level
        Security policies (``SupportsAccessPolicy``'s sibling seam for
        databases that enforce isolation themselves).

        One dedicated session, two steps: a parameter-bound
        ``EXEC sp_set_session_context @key=?, @value=?, @read_only=1``
        binds the tenant value (both key and value travel as bind
        parameters, never spliced into SQL), then the query runs on the
        same session against the view the customer's security policies
        carve out via ``SESSION_CONTEXT(N'<key>')``.

        ``@read_only=1`` makes the value immutable for the rest of the
        session — the customer's predicate can trust that no later
        statement (including one smuggled into the query text) can switch
        tenants mid-session. The flip side is one subject per session:
        because this connector's aioodbc pool hands the *same* sessions to
        every caller, setting a read-only context on a pooled connection
        would poison it (a later call for another tenant could never
        rebind the key, and the stale value would ride along on unrelated
        queries). So this method acquires a dedicated, single-use
        connection per call and closes it before returning — the context
        dies with the session (see :meth:`_acquire_dedicated_connection`).

        Fail-closed refusals, all before anything reaches the database:

        - a non-string query (``ValueError``);
        - a query the connector's read-only guard rejects — writes plus
          the SQL Server-specific surfaces such as ``EXEC``,
          ``BULK INSERT``, ``WAITFOR DELAY``
          (``ReadOnlyViolationError``);
        - a ``context_key`` that is not a plain identifier like
          ``tenant_id`` (``ValueError``);
        - a ``subject`` outside db-core's strict value allow-list
          (:class:`~datalic_db_core.AccessDenied`).

        ``max_rows`` is respected the same way :meth:`execute` respects
        it: a plain SELECT without its own TOP is given
        ``TOP max_rows + 1`` and the response's ``truncated`` flag reports
        whether rows were cut.
        """
        if not isinstance(query, str):
            raise ValueError("SQL Server requires SQL query string")
        # The connector's own guard (ANSI keywords + SQL Server-specific
        # surfaces). Run on the caller's query only — the EXEC statement
        # below is composed here from a validated key and bound
        # parameters, and would (correctly) trip the guard's EXEC rule.
        self.enforce_read_only(query)
        if (
            not isinstance(context_key, str)
            or _SESSION_CONTEXT_KEY_RE.fullmatch(context_key) is None
        ):
            raise ValueError(
                f"context_key must be a plain identifier like 'tenant_id', "
                f"got {context_key!r} — refusing (fail closed)"
            )
        try:
            subject = validate_subject(subject)
        except ValueError as e:
            raise AccessDenied(str(e)) from e

        start = time.perf_counter()

        # Same max_rows treatment as execute: give a plain SELECT that
        # carries no TOP a TOP max_rows + 1, so truncation is detectable.
        q = query
        q_upper = query.upper().strip()
        if max_rows and "TOP" not in q_upper and q_upper.startswith("SELECT"):
            q = f"SELECT TOP {max_rows + 1} " + query.strip()[len("SELECT "):]

        conn = await self._acquire_dedicated_connection()
        try:
            async with conn.cursor() as cur:
                # Key and value are bind parameters — never spliced into
                # the statement text. @read_only=1 pins the value for the
                # session, which lives exactly as long as this call.
                await cur.execute(
                    "EXEC sp_set_session_context @key=?, @value=?, @read_only=1",
                    context_key, subject,
                )
                await cur.execute(q)
                rows = await cur.fetchall()
                columns = [d[0] for d in cur.description] if cur.description else []
        finally:
            await conn.close()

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
            database_type="sqlserver",
            query=query,
            truncated=bool(truncated),
        )

    async def _acquire_dedicated_connection(self):
        """Open a single-use connection outside the shared pool.

        :meth:`execute_session_context` needs a session no other caller
        will ever see: ``sp_set_session_context ... @read_only=1`` makes
        the tenant value immutable for the session's whole lifetime, and
        the aioodbc pool reuses sessions across callers — a read-only
        context set on a pooled session could neither be rebound for the
        next tenant nor cleared. A dedicated connection scopes the context
        to exactly one call; the caller closes it in a ``finally``.
        """
        import aioodbc
        return await aioodbc.connect(dsn=self._build_connection_string())

    # --- Metadata ---

    async def get_version(self) -> str:
        async with self._pool.acquire() as conn:
            async with conn.cursor() as cur:
                await cur.execute("SELECT @@VERSION")
                r = await cur.fetchone()
                return r[0] if r else "Unknown"

    async def get_database_stats(self) -> DatabaseStats:
        async with self._pool.acquire() as conn:
            async with conn.cursor() as cur:
                await cur.execute("SELECT @@VERSION")
                ver = (await cur.fetchone())[0]

                await cur.execute(
                    "SELECT DB_NAME() AS db_name, "
                    "SUM(size * 8 * 1024) AS size_bytes "
                    "FROM sys.database_files"
                )
                db_row = await cur.fetchone()

                await cur.execute(
                    "SELECT COUNT(*) FROM INFORMATION_SCHEMA.TABLES "
                    "WHERE TABLE_TYPE = 'BASE TABLE'"
                )
                table_count = (await cur.fetchone())[0]

                await cur.execute(
                    "SELECT COUNT(*) FROM sys.dm_exec_sessions WHERE is_user_process = 1"
                )
                conn_count = (await cur.fetchone())[0]

        size_bytes = int(db_row[1]) if db_row and db_row[1] else 0
        return DatabaseStats(
            database_name=db_row[0] if db_row else self._database,
            database_type="sqlserver",
            version=ver,
            total_size=_format_bytes(size_bytes),
            total_size_bytes=size_bytes,
            table_count=table_count or 0,
            active_connections=conn_count,
        )

    # --- EXPLAIN ---

    async def explain(
        self, query: str | dict | list, analyze: bool = False,
    ) -> ExplainResult:
        if not isinstance(query, str):
            raise ValueError("EXPLAIN requires SQL string")
        enforce_mssql_read_only(query)

        async with self._pool.acquire() as conn:
            async with conn.cursor() as cur:
                await cur.execute("SET SHOWPLAN_TEXT ON")
                try:
                    await cur.execute(query)
                    rows = await cur.fetchall()
                finally:
                    await cur.execute("SET SHOWPLAN_TEXT OFF")

        plan_text = "\n".join(str(r[0]) for r in rows) if rows else ""
        return ExplainResult(plan_text=plan_text)

    # --- Indexes ---

    async def get_indexes(self, table: str, schema: str | None = None) -> list[IndexInfo]:
        schema = schema or self._schema
        validate_identifier(table, "table name")
        async with self._pool.acquire() as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    "SELECT i.name AS index_name, "
                    "i.type_desc AS index_type, "
                    "i.is_unique, i.is_primary_key, "
                    "COL_NAME(ic.object_id, ic.column_id) AS column_name "
                    "FROM sys.indexes i "
                    "JOIN sys.index_columns ic ON i.object_id = ic.object_id "
                    "AND i.index_id = ic.index_id "
                    "JOIN sys.tables t ON i.object_id = t.object_id "
                    "JOIN sys.schemas s ON t.schema_id = s.schema_id "
                    "WHERE s.name = ? AND t.name = ? AND i.name IS NOT NULL "
                    "ORDER BY i.name, ic.key_ordinal",
                    schema, table,
                )
                rows = await cur.fetchall()

        idx_map: dict[str, dict] = {}
        for r in rows:
            name = r[0]
            if name not in idx_map:
                idx_map[name] = {
                    "columns": [],
                    "type": r[1].lower() if r[1] else "nonclustered",
                    "unique": bool(r[2]),
                    "primary": bool(r[3]),
                }
            idx_map[name]["columns"].append(r[4])

        return [
            IndexInfo(
                name=name, table=table, columns=info["columns"],
                index_type=info["type"], unique=info["unique"], primary=info["primary"],
            )
            for name, info in idx_map.items()
        ]

    # --- Table stats ---

    async def get_table_stats(self, table: str, schema: str | None = None) -> TableStats:
        schema = schema or self._schema
        validate_identifier(table, "table name")
        async with self._pool.acquire() as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    "SELECT "
                    "SUM(p.rows) AS row_count, "
                    "SUM(a.total_pages) * 8 * 1024 AS total_bytes, "
                    "SUM(CASE WHEN i.type_desc = 'NONCLUSTERED' "
                    "    THEN a.total_pages ELSE 0 END) * 8 * 1024 AS index_bytes "
                    "FROM sys.tables t "
                    "JOIN sys.schemas s ON t.schema_id = s.schema_id "
                    "JOIN sys.indexes i ON t.object_id = i.object_id "
                    "JOIN sys.partitions p ON i.object_id = p.object_id "
                    "AND i.index_id = p.index_id "
                    "JOIN sys.allocation_units a ON p.partition_id = a.container_id "
                    "WHERE s.name = ? AND t.name = ?",
                    schema, table,
                )
                r = await cur.fetchone()

        if not r or r[0] is None:
            return TableStats(name=table)

        total_bytes = int(r[1]) if r[1] else 0
        index_bytes = int(r[2]) if r[2] else 0
        return TableStats(
            name=table,
            row_count=int(r[0]) if r[0] else None,
            total_size=_format_bytes(total_bytes),
            total_size_bytes=total_bytes,
            index_size=_format_bytes(index_bytes),
            index_size_bytes=index_bytes,
        )

    # --- DDL ---

    async def get_ddl(self, table: str, schema: str | None = None) -> str:
        validate_identifier(table, "table name")
        schema = schema or self._schema
        desc = await self.describe_table(table, schema)
        indexes = await self.get_indexes(table, schema)

        lines = [f"CREATE TABLE [{schema}].[{table}] ("]
        for col in desc.columns:
            nullable = "" if col.nullable else " NOT NULL"
            pk = " PRIMARY KEY" if col.primary_key else ""
            default = f" DEFAULT {col.default_value}" if col.default_value else ""
            lines.append(f"    [{col.name}] {col.native_type}{nullable}{pk}{default},")
        if lines[-1].endswith(","):
            lines[-1] = lines[-1][:-1]
        lines.append(");")

        for idx in indexes:
            if idx.primary:
                continue
            unique = "UNIQUE " if idx.unique else ""
            cols = ", ".join(f"[{c}]" for c in idx.columns)
            lines.append(
                f"CREATE {unique}INDEX [{idx.name}] ON [{schema}].[{table}] ({cols});"
            )

        return "\n".join(lines)

    # --- Slow queries ---

    async def get_slow_queries(self, limit: int = 10) -> list[SlowQuery]:
        try:
            async with self._pool.acquire() as conn:
                async with conn.cursor() as cur:
                    await cur.execute(
                        "SELECT TOP (?) "
                        "SUBSTRING(st.text, 1, 500) AS query_text, "
                        "qs.execution_count, "
                        "qs.total_elapsed_time / 1000.0 / qs.execution_count AS avg_ms, "
                        "qs.total_elapsed_time / 1000.0 AS total_ms, "
                        "qs.total_rows "
                        "FROM sys.dm_exec_query_stats qs "
                        "CROSS APPLY sys.dm_exec_sql_text(qs.sql_handle) st "
                        "WHERE st.text IS NOT NULL "
                        "ORDER BY qs.total_elapsed_time / qs.execution_count DESC",
                        limit,
                    )
                    rows = await cur.fetchall()
        except Exception:
            return []

        return [
            SlowQuery(
                query=r[0] or "",
                calls=r[1],
                avg_time_ms=float(r[2] or 0),
                total_time_ms=float(r[3] or 0),
                rows_returned=r[4],
            )
            for r in rows
        ]

    # --- Running queries ---

    async def get_running_queries(self) -> list[RunningQuery]:
        async with self._pool.acquire() as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    "SELECT r.session_id, "
                    "SUBSTRING(st.text, 1, 500) AS query_text, "
                    "r.status, "
                    "r.total_elapsed_time AS duration_ms, "
                    "s.login_name, "
                    "DB_NAME(r.database_id) AS db_name, "
                    "r.wait_type "
                    "FROM sys.dm_exec_requests r "
                    "JOIN sys.dm_exec_sessions s ON r.session_id = s.session_id "
                    "CROSS APPLY sys.dm_exec_sql_text(r.sql_handle) st "
                    "WHERE s.is_user_process = 1 "
                    "ORDER BY r.total_elapsed_time DESC"
                )
                rows = await cur.fetchall()

        return [
            RunningQuery(
                pid=str(r[0]),
                query=r[1] or "",
                state=r[2] or "running",
                duration_ms=float(r[3] or 0),
                user=r[4],
                database=r[5],
                wait_event=r[6],
            )
            for r in rows
        ]

    # --- Column Stats (Semantic Layer) ---

    async def get_column_stats(
        self, table: str, schema: str | None = None
    ) -> dict[str, ColumnStats]:
        """Get per-column statistics for SQL Server."""
        schema = schema or self._schema
        validate_identifier(table, "table name")
        validate_identifier(schema, "schema name")

        result: dict[str, ColumnStats] = {}
        qt = f"[{schema}].[{table}]"

        async with self._pool.acquire() as conn:
            async with conn.cursor() as cur:
                # Total rows
                await cur.execute(f"SELECT COUNT(*) AS cnt FROM {qt}")
                row = await cur.fetchone()
                total_rows = int(row[0]) if row else 0

                # Column list
                await cur.execute(
                    "SELECT COLUMN_NAME, DATA_TYPE FROM INFORMATION_SCHEMA.COLUMNS "
                    "WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? "
                    "ORDER BY ORDINAL_POSITION",
                    schema, table,
                )
                col_rows = await cur.fetchall()

                for col_row in col_rows:
                    col_name = col_row[0]
                    col_type = col_row[1].lower()
                    qc = f"[{col_name}]"
                    stats = ColumnStats(total_count=total_rows)

                    try:
                        await cur.execute(
                            f"SELECT COUNT(DISTINCT {qc}) AS dc, "
                            f"SUM(CASE WHEN {qc} IS NULL THEN 1 ELSE 0 END) AS nc "
                            f"FROM {qt}"
                        )
                        r = await cur.fetchone()
                        if r:
                            stats.distinct_count = int(r[0] or 0)
                            stats.null_count = int(r[1] or 0)
                            stats.null_percentage = stats.null_count / total_rows if total_rows > 0 else 0
                            stats.is_unique = stats.distinct_count >= (total_rows - stats.null_count) * 0.99
                            stats.is_categorical = 0 < stats.distinct_count <= 50
                    except Exception:
                        pass

                    # Numeric min/max/avg
                    if col_type in ("int", "bigint", "smallint", "tinyint",
                                    "decimal", "numeric", "float", "real", "money", "smallmoney"):
                        try:
                            await cur.execute(
                                f"SELECT MIN({qc}), MAX({qc}), AVG(CAST({qc} AS FLOAT)) "
                                f"FROM {qt}"
                            )
                            r = await cur.fetchone()
                            if r and r[0] is not None:
                                stats.min_value = r[0]
                                stats.max_value = r[1]
                                stats.avg_value = float(r[2]) if r[2] is not None else None
                        except Exception:
                            pass
                    elif col_type in ("date", "datetime", "datetime2", "smalldatetime", "datetimeoffset"):
                        try:
                            await cur.execute(
                                f"SELECT CAST(MIN({qc}) AS VARCHAR), CAST(MAX({qc}) AS VARCHAR) "
                                f"FROM {qt}"
                            )
                            r = await cur.fetchone()
                            if r and r[0] is not None:
                                stats.min_value = r[0]
                                stats.max_value = r[1]
                        except Exception:
                            pass

                    # Top values for categorical
                    if stats.is_categorical:
                        try:
                            await cur.execute(
                                f"SELECT TOP 20 CAST({qc} AS VARCHAR) AS val, COUNT(*) AS cnt "
                                f"FROM {qt} WHERE {qc} IS NOT NULL "
                                f"GROUP BY {qc} ORDER BY cnt DESC"
                            )
                            top_rows = await cur.fetchall()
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

    # --- Sample ---

    async def sample(self, table: str, limit: int = 5) -> QueryResponse:
        validate_identifier(table, "table name")
        return await self.execute(
            f"SELECT TOP {int(limit)} * FROM [{self._schema}].[{table}]",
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

        SQL Server's OFFSET/FETCH paging requires an ORDER BY; ``(SELECT NULL)``
        is the standard stable no-op ordering so the preview grid can page
        without imposing a column choice. (TOP, used by sample(), can't offset.)
        An optional ``order_by`` (column quoted ``[col]`` in SQL Server dialect)
        replaces the no-op ordering so the grid can sort.
        """
        validate_identifier(table, "table name")
        direction = (order_dir or "asc").lower()
        if direction not in ("asc", "desc"):
            raise ValueError(
                f"unknown sort direction: {order_dir!r} (expected 'asc' or 'desc')"
            )
        if order_by:
            order_clause = f"ORDER BY {quote_identifier(order_by, '[')} {direction.upper()}"
        else:
            order_clause = "ORDER BY (SELECT NULL)"
        return await self.execute(
            f"SELECT * FROM [{self._schema}].[{table}] {order_clause} "
            f"OFFSET {int(offset)} ROWS FETCH NEXT {int(limit)} ROWS ONLY",
            max_rows=limit,
        )

    async def count_rows(self, table: str, schema: str | None = None) -> int:
        """Exact row count (datalic_db_core.SupportsRowCount).

        The browse grid pairs this with read_rows to show the full total. An
        exact COUNT(*) — not the sys.partitions estimate describe_table uses —
        because a paging UI's "row X of N" must be right.
        """
        sch = schema or self._schema
        validate_identifier(table, "table name")
        validate_identifier(sch, "schema name")
        async with self._pool.acquire() as conn:
            async with conn.cursor() as cur:
                await cur.execute(f"SELECT COUNT(*) FROM [{sch}].[{table}]")
                row = await cur.fetchone()
        return int(row[0]) if row else 0

    async def count_query(self, query: str | dict | list) -> int:
        """Exact row count of an arbitrary query result (SupportsQueryCount).

        Lets the Console result footer show an exact "X of N" total instead of
        "50+ rows". Wraps the user's query as a derived table so an explicit
        TOP or OFFSET/FETCH clause in the query is honored — the count reflects
        the rows the query actually returns, not the whole base table.

        The derived-table alias ``AS _c`` and the T-SQL subquery wrap live here
        in the SQL Server driver, not in the cross-dialect caller. Trailing
        semicolons are stripped because SQL Server does not accept a statement
        terminator inside a derived table.
        """
        if not isinstance(query, str):
            raise ValueError("SQL Server requires SQL query string")
        self.enforce_read_only(query)
        inner = query.rstrip("; \n\t")
        async with self._pool.acquire() as conn:
            async with conn.cursor() as cur:
                await cur.execute(f"SELECT COUNT(*) FROM ({inner}) AS _c")
                row = await cur.fetchone()
        return int(row[0]) if row else 0

    # =========================================================================
    # BaseSQLColumnStatsMixin plumbing (for analyze_column)
    # =========================================================================
    #
    # The mixin's analyze_column composes the rich single-column envelope
    # the agent's tool layer expects.
    # SQL Server uses square-bracket identifier quoting, which the mixin's
    # default ``_quote`` already handles when ``IDENTIFIER_QUOTE_CHAR`` is
    # provided — but its default is double-quote. Override here to return
    # ``[name]`` so generated SQL hits SQL Server's parser correctly.

    async def _execute_stats_query(
        self, query: str, params: list | None = None
    ) -> list[dict[str, Any]]:
        """Run a stats query via the connection pool; return list[dict].

        The mixin builds parameter-less queries (identifiers are pre-
        quoted via ``_quote``), so ``params`` is normally None. Kept
        in the signature for forward compatibility with mixin updates.
        """
        if self._pool is None:
            await self.connect()
        async with self._pool.acquire() as conn:
            async with conn.cursor() as cur:
                if params:
                    await cur.execute(query, params)
                else:
                    await cur.execute(query)
                rows = await cur.fetchall()
                cols = [d[0] for d in cur.description] if cur.description else []
        return [dict(zip(cols, r)) for r in rows]

    @staticmethod
    def _quote(name: str) -> str:
        """SQL Server identifier quoting: ``[name]``.

        Doubles any embedded ``]`` per T-SQL escaping rules; the mixin
        default ``"name"`` would parse but isn't idiomatic, and breaks
        when a column name contains a double-quote.
        """
        return "[" + str(name).replace("]", "]]") + "]"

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
        """Block destructive SQL on read-only.

        Layers: ANSI keywords + SQL Server specifics — BULK INSERT,
        WAITFOR DELAY (DoS), xp_cmdshell, EXEC/EXECUTE of stored procs,
        OPENQUERY/OPENROWSET (federation routes — logged).
        """
        # Structural guard first: one parsed read statement, no write
        # or side-effecting function anywhere in the tree.
        raise_if_not_read_only(query)
        if is_destructive_sql(query, dialect="sqlserver"):
            raise ReadOnlyViolationError(READ_ONLY_ERROR_MSG)
        if _MSSQL_DESTRUCTIVE_REGEX.search(query):
            raise ReadOnlyViolationError(READ_ONLY_ERROR_MSG)
        # Federation route — log warning
        if _MSSQL_LINKED_SERVER_REGEX.search(query):
            logger.warning(
                "SQL Server linked-server access detected — "
                "federation route ()."
            )

    async def introspect_scope(self) -> dict:
        """MSSQL-2: returns SQL Server DBs (filters master/tempdb/
        model/msdb).
        """
        await self.connect()
        databases: list[dict[str, Any]] = []
        try:
            async with self._pool.acquire() as conn:
                async with conn.cursor() as cur:
                    await cur.execute(
                        "SELECT name FROM sys.databases "
                        "WHERE name NOT IN ('master','tempdb','model','msdb') "
                        "ORDER BY name"
                    )
                    rows = await cur.fetchall()
                    for r in rows:
                        db_name = r[0]
                        databases.append({
                            "name": db_name,
                            "schema_count": 0,  # populated lazily; expensive cross-DB count
                            "table_count": 0,
                        })
        except Exception as e:
            logger.warning("introspect_scope failed: %s", e, exc_info=True)
        return {"databases": databases, "objects": []}


# ── MSSQL-1: dialect-specific destructive surface ───────────────────
import re as _re  # noqa: E402

_MSSQL_DESTRUCTIVE_REGEX = _re.compile(
    r"(?:^|;)\s*(?:"
    r"BULK\s+INSERT|"
    r"WAITFOR\s+DELAY|"
    r"EXEC(?:UTE)?\s+(?:xp_cmdshell|sp_)|"  # system procs + sp_
    r"EXEC(?:UTE)?\s+\w+|"  # any EXEC of a stored proc
    r"MERGE\s+|"
    r"SELECT\s+.+?\s+INTO\s+\w+|"  # SELECT INTO creates table
    r"GRANT\s+|REVOKE\s+|DENY\s+|"
    r"CREATE\s+(?:LOGIN|USER|ROLE)|"
    r"DROP\s+(?:LOGIN|USER|ROLE)"
    r")",
    _re.IGNORECASE | _re.MULTILINE | _re.DOTALL,
)
_MSSQL_LINKED_SERVER_REGEX = _re.compile(
    r"\b(?:OPENQUERY|OPENROWSET|OPENDATASOURCE)\s*\(",
    _re.IGNORECASE,
)


def _format_bytes(n: int) -> str:
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if n < 1024:
            return f"{n:.1f} {unit}" if n != int(n) else f"{n} {unit}"
        n /= 1024
    return f"{n:.1f} PB"
