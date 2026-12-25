"""SAP HANA connector — wraps ``hdbcli`` behind datalic-db-core's interfaces.

Catalog reads use the ``SYS`` views (``SCHEMAS``, ``TABLES``, ``VIEWS``,
``TABLE_COLUMNS``, ``CONSTRAINTS``, ``REFERENTIAL_CONSTRAINTS``,
``INDEXES``); statistics and monitoring use the ``M_*`` monitoring views.

Everything the agent or a caller writes goes through the read-only guard
(``read_guard.py``) and then runs in a ``SET TRANSACTION READ ONLY``
transaction that is always rolled back.
"""

from __future__ import annotations

import asyncio
import logging
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Callable

from sqlglot import expressions as exp

from datalic_db_core import (
    CONSTRAINT_CHECK,
    CONSTRAINT_FOREIGN_KEY,
    CONSTRAINT_PRIMARY_KEY,
    CONSTRAINT_UNIQUE,
    BaseSQLColumnStatsMixin,
    ColumnInfo,
    ConstraintInfo,
    DatabaseStats,
    IndexInfo,
    QueryResponse,
    RunningQuery,
    SchemaResponse,
    SlowQuery,
    TableStats,
    classify_result_columns_sql,
    normalize_type,
)
from datalic_db_core.security import validate_identifier

from datalic_saphana.authoring import AUTHORING_GUIDANCE
from datalic_saphana.read_guard import (
    HanaStatement,
    enforce_hana_read_only,
    raise_if_not_read_only,
)
from datalic_saphana.session import open_session

logger = logging.getLogger(__name__)

#: Schemas owned by HANA itself, hidden from the navigator.
SYSTEM_SCHEMA_PREFIXES = ("SYS", "_SYS", "SAP_", "HANA_XS_BASE", "UIS", "XSSQLCC_")

# HANA type names → names db-core's type normaliser and stats mixin know.
_TYPE_ALIASES = {
    "seconddate": "timestamp",
    "shorttext": "varchar",
    "alphanum": "varchar",
    "smalldecimal": "decimal",
    "nclob": "clob",
    "text": "clob",
    "bintext": "clob",
    "nvarchar": "varchar",
    "nchar": "char",
}

_DIRECTIONS = ("asc", "desc")


def _direction(order_dir: str | None) -> str:
    direction = (order_dir or "asc").lower()
    if direction not in _DIRECTIONS:
        raise ValueError(f"unknown sort direction: {order_dir!r} (expected 'asc' or 'desc')")
    return direction.upper()


def quote_ident(name: str) -> str:
    """HANA delimited identifier: ``"name"``."""
    validate_identifier(name, "identifier")
    return '"' + name.replace('"', '""') + '"'


def fold_ident(name: str) -> str:
    """Catalog spelling: HANA stores unquoted identifiers in upper case."""
    if name and name == name.lower() and name.replace("_", "").isalnum():
        return name.upper()
    return name


def _stats_type(type_name: str) -> str:
    base = (type_name or "").strip().lower()
    return _TYPE_ALIASES.get(base, base)


def _native_type(type_name: str, length: Any, scale: Any) -> str:
    t = (type_name or "").strip().upper()
    if t in ("VARCHAR", "NVARCHAR", "CHAR", "NCHAR", "VARBINARY", "ALPHANUM", "SHORTTEXT") and length:
        return f"{t}({length})"
    if t == "DECIMAL" and length is not None and scale is not None:
        return f"DECIMAL({length},{scale})"
    return t


def _fmt_bytes(n: float) -> str:
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if n < 1024:
            return f"{n:.1f} {unit}" if n != int(n) else f"{int(n)} {unit}"
        n /= 1024
    return f"{n:.1f} PB"


class SapHanaConnector(BaseSQLColumnStatsMixin):
    """SAP HANA — read-only by construction."""

    database_type = "saphana"
    # Query-writing note for the model (datalic_db_core.authoring_guidance).
    authoring_guidance = AUTHORING_GUIDANCE

    def __init__(
        self,
        config: dict[str, Any],
        *,
        session_factory: Callable[[dict[str, Any]], Any] | None = None,
    ) -> None:
        self.config = config
        self._session_factory = session_factory or open_session
        self._session: Any = None
        self._executor: ThreadPoolExecutor | None = None
        self._lock = asyncio.Lock()
        user = config.get("username") or config.get("user") or ""
        self._schema = fold_ident(config.get("schema") or user)

    # ------------------------------------------------------------------
    # Connection
    # ------------------------------------------------------------------

    def _pool(self) -> ThreadPoolExecutor:
        # One worker thread per connector: the connection is used from one
        # thread only, and statements on it run one at a time.
        if self._executor is None:
            self._executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix="datalic-saphana")
        return self._executor

    async def connect(self) -> None:
        """Open the connection (autocommit off) if it is not open yet."""
        if self._session is not None:
            return
        loop = asyncio.get_running_loop()
        self._session = await loop.run_in_executor(
            self._pool(), self._session_factory, self.config,
        )

    async def disconnect(self) -> None:
        """Close the connection and its worker thread."""
        session, self._session = self._session, None
        if session is not None:
            loop = asyncio.get_running_loop()
            try:
                await loop.run_in_executor(self._pool(), session.close)
            except Exception as e:  # noqa: BLE001 — closing a dead link is not an error
                logger.warning("[saphana] close failed: %s", e, exc_info=True)
        if self._executor is not None:
            self._executor.shutdown(wait=False)
            self._executor = None

    async def test_connection(self) -> bool:
        """Return True when a trivial query round-trips."""
        try:
            await self._query("SELECT 1 FROM DUMMY")
            return True
        except Exception as e:  # noqa: BLE001 — the answer is the boolean
            logger.warning("[saphana] test_connection failed: %s", e, exc_info=True)
            return False

    def _run_sync(
        self, sql: str, params: list[Any] | None, max_rows: int | None,
        timeout_seconds: int | None,
    ) -> tuple[list[str], list[tuple]]:
        try:
            return self._session.query(sql, params, max_rows, timeout_seconds)
        finally:
            # Every statement ends its (read-only) transaction.
            try:
                self._session.rollback()
            except Exception as e:  # noqa: BLE001
                logger.warning("[saphana] rollback after statement failed: %s", e, exc_info=True)

    async def _query(
        self, sql: str, params: list[Any] | None = None, *,
        max_rows: int | None = None, timeout_seconds: int | None = None,
    ) -> tuple[list[str], list[tuple]]:
        await self.connect()
        loop = asyncio.get_running_loop()
        async with self._lock:
            return await loop.run_in_executor(
                self._pool(), self._run_sync, sql, params, max_rows, timeout_seconds,
            )

    async def _rows(self, sql: str, params: list[Any] | None = None) -> list[dict[str, Any]]:
        cols, rows = await self._query(sql, params)
        keys = [c.lower() for c in cols]
        return [dict(zip(keys, r)) for r in rows]

    # ------------------------------------------------------------------
    # Introspection
    # ------------------------------------------------------------------

    async def get_version(self) -> str:
        """Server version string."""
        rows = await self._rows("SELECT VERSION FROM SYS.M_DATABASE")
        return f"SAP HANA {rows[0]['version']}" if rows else "SAP HANA"

    async def list_databases(self) -> list[str]:
        """The tenant database this connection is attached to."""
        rows = await self._rows("SELECT DATABASE_NAME FROM SYS.M_DATABASE")
        return [str(rows[0]["database_name"])] if rows else []

    async def list_schemas(self) -> list[str]:
        """Schemas the user can use (HANA's own schemas hidden)."""
        rows = await self._rows(
            "SELECT SCHEMA_NAME FROM SYS.SCHEMAS WHERE HAS_PRIVILEGES = 'TRUE' ORDER BY SCHEMA_NAME",
        )
        return [r["schema_name"] for r in rows
                if not str(r["schema_name"]).startswith(SYSTEM_SCHEMA_PREFIXES)]

    def _schema_of(self, schema: str | None) -> str:
        s = fold_ident(schema) if schema else self._schema
        validate_identifier(s, "schema name")
        return s

    async def list_tables(self, schema: str | None = None) -> list[dict[str, str]]:
        """Tables (row and column store, virtual) with the quoted form."""
        s = self._schema_of(schema)
        rows = await self._rows(
            "SELECT TABLE_NAME, TABLE_TYPE FROM SYS.TABLES WHERE SCHEMA_NAME = ? "
            "AND IS_SYSTEM_TABLE = 'FALSE' ORDER BY TABLE_NAME",
            [s],
        )
        return [
            {"name": r["table_name"], "schema": s,
             "fully_qualified": f"{quote_ident(s)}.{quote_ident(r['table_name'])}",
             "table_type": f"{r['table_type']} TABLE" if r["table_type"] else "TABLE"}
            for r in rows
        ]

    async def list_views(self, schema: str | None = None) -> list[dict[str, str]]:
        """Views (incl. calculation views exposed as column views)."""
        s = self._schema_of(schema)
        rows = await self._rows(
            "SELECT VIEW_NAME, VIEW_TYPE FROM SYS.VIEWS WHERE SCHEMA_NAME = ? ORDER BY VIEW_NAME",
            [s],
        )
        return [
            {"name": r["view_name"], "schema": s,
             "fully_qualified": f"{quote_ident(s)}.{quote_ident(r['view_name'])}",
             "table_type": f"{r['view_type']} VIEW" if r["view_type"] else "VIEW"}
            for r in rows
        ]

    def _resolve(self, table: str, schema: str | None) -> tuple[str, str]:
        validate_identifier(table, "table name")
        return fold_ident(table), self._schema_of(schema)

    async def _foreign_keys(self, table: str, schema: str) -> list[dict[str, Any]]:
        return await self._rows(
            "SELECT CONSTRAINT_NAME, COLUMN_NAME, REFERENCED_SCHEMA_NAME, REFERENCED_TABLE_NAME, "
            "REFERENCED_COLUMN_NAME, UPDATE_RULE, DELETE_RULE FROM SYS.REFERENTIAL_CONSTRAINTS "
            "WHERE SCHEMA_NAME = ? AND TABLE_NAME = ? ORDER BY CONSTRAINT_NAME, POSITION",
            [schema, table],
        )

    async def _keys(self, table: str, schema: str) -> list[dict[str, Any]]:
        return await self._rows(
            "SELECT CONSTRAINT_NAME, COLUMN_NAME, IS_PRIMARY_KEY, IS_UNIQUE_KEY, CHECK_CONDITION "
            "FROM SYS.CONSTRAINTS WHERE SCHEMA_NAME = ? AND TABLE_NAME = ? "
            "ORDER BY CONSTRAINT_NAME, POSITION",
            [schema, table],
        )

    async def describe_table(self, table: str, schema: str | None = None) -> SchemaResponse:
        """Columns with types, nullability, defaults, primary and foreign keys."""
        t, s = self._resolve(table, schema)
        cols = await self._rows(
            "SELECT COLUMN_NAME, DATA_TYPE_NAME, LENGTH, SCALE, IS_NULLABLE, DEFAULT_VALUE, "
            "COMMENTS, POSITION FROM SYS.TABLE_COLUMNS WHERE SCHEMA_NAME = ? AND TABLE_NAME = ? "
            "UNION ALL SELECT COLUMN_NAME, DATA_TYPE_NAME, LENGTH, SCALE, IS_NULLABLE, "
            "DEFAULT_VALUE, COMMENTS, POSITION FROM SYS.VIEW_COLUMNS "
            "WHERE SCHEMA_NAME = ? AND VIEW_NAME = ? ORDER BY POSITION",
            [s, t, s, t],
        )
        keys = await self._keys(t, s)
        pk_cols = {k["column_name"] for k in keys if k["is_primary_key"] == "TRUE"}
        fk_by_col = {f["column_name"]: f"{f['referenced_table_name']}.{f['referenced_column_name']}"
                     for f in await self._foreign_keys(t, s)}
        stats = await self._rows(
            "SELECT RECORD_COUNT FROM SYS.M_TABLES WHERE SCHEMA_NAME = ? AND TABLE_NAME = ?",
            [s, t],
        )
        is_view = await self._rows(
            "SELECT COUNT(*) AS N FROM SYS.VIEWS WHERE SCHEMA_NAME = ? AND VIEW_NAME = ?", [s, t],
        )
        columns = []
        for c in cols:
            native = _native_type(c["data_type_name"], c["length"], c["scale"])
            columns.append(ColumnInfo(
                name=c["column_name"],
                data_type=normalize_type(_TYPE_ALIASES.get(native.split("(")[0].lower(), native)),
                native_type=native,
                nullable=c["is_nullable"] == "TRUE",
                primary_key=c["column_name"] in pk_cols,
                foreign_key=fk_by_col.get(c["column_name"]),
                default_value=c["default_value"],
                description=c["comments"],
            ))
        return SchemaResponse(
            name=t, database_type=self.database_type, columns=columns,
            row_count=int(stats[0]["record_count"]) if stats and stats[0]["record_count"] is not None else None,
            table_type="VIEW" if is_view and int(is_view[0]["n"]) else "TABLE",
        )

    async def get_constraints(self, table: str, schema: str | None = None) -> list[ConstraintInfo]:
        """Primary-key, unique, foreign-key and check constraints."""
        t, s = self._resolve(table, schema)
        out: dict[str, ConstraintInfo] = {}
        for k in await self._keys(t, s):
            if k["check_condition"]:
                kind = CONSTRAINT_CHECK
            elif k["is_primary_key"] == "TRUE":
                kind = CONSTRAINT_PRIMARY_KEY
            elif k["is_unique_key"] == "TRUE":
                kind = CONSTRAINT_UNIQUE
            else:
                continue
            c = out.setdefault(k["constraint_name"], ConstraintInfo(
                name=k["constraint_name"], kind=kind, table=t,
                check_clause=k["check_condition"] if kind == CONSTRAINT_CHECK else None,
            ))
            if k["column_name"] and kind != CONSTRAINT_CHECK:
                c.columns.append(k["column_name"])
        for f in await self._foreign_keys(t, s):
            c = out.setdefault(f["constraint_name"], ConstraintInfo(
                name=f["constraint_name"], kind=CONSTRAINT_FOREIGN_KEY, table=t,
                referenced_table=f"{f['referenced_schema_name']}.{f['referenced_table_name']}",
                on_update=f["update_rule"], on_delete=f["delete_rule"],
            ))
            c.columns.append(f["column_name"])
            c.referenced_columns.append(f["referenced_column_name"])
        return list(out.values())

    async def get_indexes(self, table: str, schema: str | None = None) -> list[IndexInfo]:
        """Indexes with their columns (``SYS.INDEXES`` / ``SYS.INDEX_COLUMNS``)."""
        t, s = self._resolve(table, schema)
        rows = await self._rows(
            "SELECT i.INDEX_NAME, i.INDEX_TYPE, i.CONSTRAINT, c.COLUMN_NAME FROM SYS.INDEXES i "
            "JOIN SYS.INDEX_COLUMNS c ON c.SCHEMA_NAME = i.SCHEMA_NAME "
            "AND c.TABLE_NAME = i.TABLE_NAME AND c.INDEX_NAME = i.INDEX_NAME "
            "WHERE i.SCHEMA_NAME = ? AND i.TABLE_NAME = ? ORDER BY i.INDEX_NAME, c.POSITION",
            [s, t],
        )
        out: dict[str, IndexInfo] = {}
        for r in rows:
            constraint = str(r["constraint"] or "")
            idx = out.setdefault(r["index_name"], IndexInfo(
                name=r["index_name"], table=t, index_type=str(r["index_type"] or "").lower(),
                unique="UNIQUE" in constraint or "PRIMARY" in constraint,
                primary="PRIMARY" in constraint,
            ))
            idx.columns.append(r["column_name"])
        return list(out.values())

    async def get_table_stats(self, table: str, schema: str | None = None) -> TableStats:
        """Row count and memory / disk size from ``SYS.M_TABLES``."""
        t, s = self._resolve(table, schema)
        rows = await self._rows(
            "SELECT RECORD_COUNT, TABLE_SIZE, IS_COLUMN_TABLE FROM SYS.M_TABLES "
            "WHERE SCHEMA_NAME = ? AND TABLE_NAME = ?",
            [s, t],
        )
        if not rows:
            return TableStats(name=t)
        r = rows[0]
        size = int(r["table_size"]) if r["table_size"] is not None else None
        return TableStats(
            name=t, row_count=int(r["record_count"]) if r["record_count"] is not None else None,
            total_size=_fmt_bytes(size) if size is not None else None, total_size_bytes=size,
            extra={"column_store": r["is_column_table"] == "TRUE"},
        )

    async def get_database_stats(self) -> DatabaseStats:
        """Tenant name, version, table count, data size and connections."""
        db = await self._rows("SELECT DATABASE_NAME, VERSION FROM SYS.M_DATABASE")
        tables = await self._rows(
            "SELECT COUNT(*) AS N, SUM(TABLE_SIZE) AS B FROM SYS.M_TABLES "
            "WHERE SCHEMA_NAME NOT LIKE '%SYS%'",
        )
        conns = await self._rows(
            "SELECT COUNT(*) AS N FROM SYS.M_CONNECTIONS WHERE CONNECTION_STATUS <> ''",
        )
        size = int(tables[0]["b"]) if tables and tables[0]["b"] is not None else None
        return DatabaseStats(
            database_name=str(db[0]["database_name"]) if db else "",
            database_type=self.database_type,
            version=f"SAP HANA {db[0]['version']}" if db else "SAP HANA",
            total_size=_fmt_bytes(size) if size is not None else None, total_size_bytes=size,
            table_count=int(tables[0]["n"]) if tables else 0,
            active_connections=int(conns[0]["n"]) if conns else None,
        )

    async def get_running_queries(self) -> list[RunningQuery]:
        """Statements executing now (``M_ACTIVE_STATEMENTS``)."""
        rows = await self._rows(
            "SELECT s.CONNECTION_ID, SUBSTRING(s.STATEMENT_STRING, 1, 500) AS STMT, "
            "s.STATEMENT_STATUS, NANO100_BETWEEN(s.LAST_EXECUTED_TIME, CURRENT_TIMESTAMP) / 10000 "
            "AS MS, c.USER_NAME, c.CURRENT_SCHEMA_NAME FROM SYS.M_ACTIVE_STATEMENTS s "
            "LEFT JOIN SYS.M_CONNECTIONS c ON c.CONNECTION_ID = s.CONNECTION_ID "
            "WHERE s.STATEMENT_STATUS = 'ACTIVE' AND s.CONNECTION_ID <> CURRENT_CONNECTION",
        )
        return [
            RunningQuery(pid=str(r["connection_id"]), query=r["stmt"] or "",
                         state=str(r["statement_status"] or "active").lower(),
                         duration_ms=float(r["ms"] or 0), user=r["user_name"],
                         database=r["current_schema_name"])
            for r in rows
        ]

    async def get_slow_queries(self, limit: int = 10) -> list[SlowQuery]:
        """Slowest statements in the SQL plan cache (``M_SQL_PLAN_CACHE``; times in µs)."""
        n = max(1, min(int(limit), 1000))
        rows = await self._rows(
            "SELECT SUBSTRING(STATEMENT_STRING, 1, 500) AS STMT, EXECUTION_COUNT, "
            "TOTAL_EXECUTION_TIME, AVG_EXECUTION_TIME, TOTAL_RESULT_RECORD_COUNT, USER_NAME, "
            "SCHEMA_NAME FROM SYS.M_SQL_PLAN_CACHE WHERE EXECUTION_COUNT > 0 "
            f"ORDER BY AVG_EXECUTION_TIME DESC LIMIT {n}",
        )
        return [
            SlowQuery(query=r["stmt"] or "", calls=int(r["execution_count"] or 0),
                      avg_time_ms=float(r["avg_execution_time"] or 0) / 1000.0,
                      total_time_ms=float(r["total_execution_time"] or 0) / 1000.0,
                      rows_returned=r["total_result_record_count"], user=r["user_name"],
                      database=r["schema_name"])
            for r in rows
        ]

    async def introspect_scope(self) -> dict:
        """The tenant database and its schemas, for the scope picker."""
        databases: list[dict[str, Any]] = []
        try:
            names = await self.list_databases()
            schemas = await self.list_schemas()
            for name in names:
                databases.append({"name": name, "schema_count": len(schemas), "table_count": 0,
                                  "schemas": schemas})
        except Exception as e:  # noqa: BLE001 — scope discovery must not break connect
            logger.warning("[saphana] introspect_scope failed: %s", e, exc_info=True)
        return {"databases": databases, "objects": []}

    # ------------------------------------------------------------------
    # Query execution
    # ------------------------------------------------------------------

    def enforce_read_only(self, query: str) -> None:
        """Raise ``ReadOnlyViolationError`` unless ``query`` is one HANA read."""
        raise_if_not_read_only(query)

    @staticmethod
    def _paged_sql(
        checked: HanaStatement, max_rows: int | None, order_by: str | None,
        direction: str, offset: int,
    ) -> str:
        body, suffix = checked.body, checked.suffix
        if order_by or offset:
            clauses = f" ORDER BY {quote_ident(order_by)} {direction}" if order_by else ""
            if max_rows:
                clauses += f" LIMIT {int(max_rows) + 1}"
            elif offset:
                clauses += " LIMIT NULL"  # HANA's OFFSET needs a LIMIT; NULL means no cap
            if offset:
                clauses += f" OFFSET {int(offset)}"
            return f"SELECT * FROM (\n{body}\n) AS DQ{clauses}{suffix}"
        if (
            max_rows and not checked.has_row_limit
            and isinstance(checked.statement.root, (exp.Select, exp.SetOperation))
        ):
            return f"{body}\nLIMIT {int(max_rows) + 1}{suffix}"
        return f"{body}{suffix}"

    async def execute(
        self,
        query: str | dict | list,
        max_rows: int = 1000,
        timeout_seconds: int | None = None,
        order_by: str | None = None,
        order_dir: str = "asc",
        offset: int = 0,
        cursor: str | None = None,
    ) -> QueryResponse:
        """Run one read-only statement; page / sort / cap it in HANA's spelling."""
        if not isinstance(query, str):
            raise ValueError("SAP HANA requires a SQL query string")
        checked = enforce_hana_read_only(query)
        direction = _direction(order_dir)
        sql = self._paged_sql(checked, max_rows, order_by, direction, offset)
        start = time.perf_counter()
        columns, rows = await self._query(
            sql, max_rows=(int(max_rows) + 1) if max_rows else None,
            timeout_seconds=timeout_seconds,
        )
        elapsed = int((time.perf_counter() - start) * 1000)
        truncated = bool(max_rows) and len(rows) > max_rows
        if truncated:
            rows = rows[:max_rows]
        return QueryResponse(
            columns=columns, rows=[dict(zip(columns, r)) for r in rows],
            row_count=len(rows), execution_time_ms=elapsed,
            database_type=self.database_type, query=query, truncated=truncated,
        )

    async def execute_query(self, *args: Any, **kwargs: Any) -> QueryResponse:
        """Legacy alias for :meth:`execute`."""
        return await self.execute(*args, **kwargs)

    async def sample(self, table: str, limit: int = 5) -> QueryResponse:
        """First ``limit`` rows of ``table`` in the default schema."""
        t, s = self._resolve(table, None)
        return await self.execute(
            f"SELECT * FROM {quote_ident(s)}.{quote_ident(t)} LIMIT {int(limit)}", max_rows=limit,
        )

    async def read_rows(
        self, table: str, limit: int, offset: int = 0,
        order_by: str | None = None, order_dir: str = "asc",
    ) -> QueryResponse:
        """Deterministic page of ``table`` (``LIMIT … OFFSET``)."""
        t, s = self._resolve(table, None)
        clause = f" ORDER BY {quote_ident(order_by)} {_direction(order_dir)}" if order_by else ""
        return await self.execute(
            f"SELECT * FROM {quote_ident(s)}.{quote_ident(t)}{clause} "
            f"LIMIT {int(limit)} OFFSET {int(offset)}",
            max_rows=limit,
        )

    async def count_rows(self, table: str, schema: str | None = None) -> int:
        """Exact ``COUNT(*)`` of ``table``."""
        t, s = self._resolve(table, schema)
        rows = await self._rows(f"SELECT COUNT(*) AS N FROM {quote_ident(s)}.{quote_ident(t)}")
        return int(rows[0]["n"]) if rows else 0

    async def count_query(self, query: str | dict | list) -> int:
        """Exact row count of an arbitrary read query's result."""
        if not isinstance(query, str):
            raise ValueError("SAP HANA requires a SQL query string")
        checked = enforce_hana_read_only(query)
        rows = await self._rows(
            f"SELECT COUNT(*) AS N FROM (\n{checked.body}\n) AS DQ{checked.suffix}"
        )
        return int(rows[0]["n"]) if rows else 0

    # ------------------------------------------------------------------
    # Column profiling (BaseSQLColumnStatsMixin hooks)
    # ------------------------------------------------------------------

    def _get_schema(self) -> str:
        return self._schema

    def _quote(self, identifier: str) -> str:
        return quote_ident(identifier)

    def _avg_expression(self, col: str) -> str:
        return f"AVG(CAST({col} AS DOUBLE))"

    def _stddev_expression(self, col: str) -> str:
        return f"STDDEV_SAMP({col})"

    def _cast_to_varchar(self, expr: str) -> str:
        return f"CAST({expr} AS NVARCHAR(256))"

    async def _get_columns(self, table: str, schema: str) -> list[dict[str, str]]:
        rows = await self._rows(
            "SELECT COLUMN_NAME, DATA_TYPE_NAME FROM SYS.TABLE_COLUMNS "
            "WHERE SCHEMA_NAME = ? AND TABLE_NAME = ? ORDER BY POSITION",
            [fold_ident(schema), fold_ident(table)],
        )
        return [{"column_name": r["column_name"], "data_type": _stats_type(r["data_type_name"])}
                for r in rows]

    async def _execute_stats_query(
        self, query: str, params: list | None = None,
    ) -> list[dict[str, Any]]:
        return await self._rows(query, params)

    async def analyze_column(
        self,
        table: str,
        column: str,
        where_clause: str | None = None,
        top_n: int = 10,
        schema: str | None = None,
    ) -> dict[str, Any]:
        """Single-column profile; the model-written ``where_clause`` is guarded first."""
        t, s = self._resolve(table, schema)
        if where_clause:
            enforce_hana_read_only(
                f"SELECT 1 FROM {quote_ident(s)}.{quote_ident(t)} WHERE ({where_clause})"
            )
        return await super().analyze_column(
            table=t, column=column, where_clause=where_clause, top_n=top_n, schema=s,
        )

    def classify_result_columns(self, columns: list, rows: list):
        """Chart-axis classification: the SQL-family default."""
        return classify_result_columns_sql(columns, rows)


__all__ = ["SapHanaConnector", "fold_ident", "quote_ident"]
