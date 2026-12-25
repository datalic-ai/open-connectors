"""Exasol connector — wraps ``pyexasol`` behind datalic-db-core's interfaces.

Catalog reads use the ``EXA_ALL_*`` system views; sessions use
``EXA_ALL_SESSIONS`` and slow queries the audit log
(``EXA_STATISTICS.EXA_DBA_AUDIT_SQL``). Exasol creates and drops its
indexes itself, so there is no index listing.

Everything the agent or a caller writes goes through the read-only guard
(``read_guard.py``) and then runs inside a transaction that is always
rolled back.
"""

from __future__ import annotations

import asyncio
import logging
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Callable

from sqlglot import expressions as exp

from datalic_db_core import (
    CONSTRAINT_FOREIGN_KEY,
    CONSTRAINT_PRIMARY_KEY,
    BaseSQLColumnStatsMixin,
    ColumnInfo,
    ConstraintInfo,
    DatabaseStats,
    QueryResponse,
    RunningQuery,
    SchemaResponse,
    SlowQuery,
    TableStats,
    classify_result_columns_sql,
    normalize_type,
)
from datalic_db_core.security import validate_identifier

from datalic_exasol.authoring import AUTHORING_GUIDANCE
from datalic_exasol.read_guard import (
    ExasolStatement,
    enforce_exasol_read_only,
    raise_if_not_read_only,
)
from datalic_exasol.session import open_session

logger = logging.getLogger(__name__)

#: Schemas owned by Exasol itself, hidden from the navigator.
SYSTEM_SCHEMAS = frozenset({"SYS", "EXA_STATISTICS"})

# Exasol type names → names db-core's type normaliser and stats mixin know.
_TYPE_ALIASES = {
    "double": "double",
    "geometry": "text",
    "hashtype": "varchar",
    "timestamp with local time zone": "timestamp",
    "interval year to month": "interval",
    "interval day to second": "interval",
}

_DIRECTIONS = ("asc", "desc")


def _direction(order_dir: str | None) -> str:
    direction = (order_dir or "asc").lower()
    if direction not in _DIRECTIONS:
        raise ValueError(f"unknown sort direction: {order_dir!r} (expected 'asc' or 'desc')")
    return direction.upper()


def quote_ident(name: str) -> str:
    """Exasol delimited identifier: ``"name"``."""
    validate_identifier(name, "identifier")
    return '"' + name.replace('"', '""') + '"'


def fold_ident(name: str) -> str:
    """Catalog spelling: Exasol stores unquoted identifiers in upper case."""
    if name and name == name.lower() and name.replace("_", "").isalnum():
        return name.upper()
    return name


def _stats_type(column_type: str) -> str:
    base = (column_type or "").strip().lower().split("(")[0].strip()
    return _TYPE_ALIASES.get(base, base)


def _fmt_bytes(n: float) -> str:
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if n < 1024:
            return f"{n:.1f} {unit}" if n != int(n) else f"{int(n)} {unit}"
        n /= 1024
    return f"{n:.1f} PB"


class ExasolConnector(BaseSQLColumnStatsMixin):
    """Exasol — read-only by construction."""

    database_type = "exasol"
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
            self._executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix="datalic-exasol")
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
                logger.warning("[exasol] close failed: %s", e, exc_info=True)
        if self._executor is not None:
            self._executor.shutdown(wait=False)
            self._executor = None

    async def test_connection(self) -> bool:
        """Return True when a trivial query round-trips."""
        try:
            await self._query("SELECT 1")
            return True
        except Exception as e:  # noqa: BLE001 — the answer is the boolean
            logger.warning("[exasol] test_connection failed: %s", e, exc_info=True)
            return False

    def _run_sync(
        self, sql: str, params: list[Any] | None, max_rows: int | None,
        timeout_seconds: int | None,
    ) -> tuple[list[str], list[tuple]]:
        try:
            return self._session.query(sql, params, max_rows, timeout_seconds)
        finally:
            # Every statement ends in a rollback: nothing a statement did
            # survives it, and the next one starts a fresh transaction.
            try:
                self._session.rollback()
            except Exception as e:  # noqa: BLE001
                logger.warning("[exasol] rollback after statement failed: %s", e, exc_info=True)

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
        rows = await self._rows(
            "SELECT PARAM_VALUE FROM EXA_METADATA WHERE PARAM_NAME = 'databaseProductVersion'",
        )
        return f"Exasol {rows[0]['param_value']}" if rows else "Exasol"

    async def list_databases(self) -> list[str]:
        """The cluster's single database (Exasol has one per cluster; it has no SQL name)."""
        return [str(self.config.get("database") or "EXASOL")]

    async def list_schemas(self) -> list[str]:
        """User schemas (Exasol's own schemas hidden)."""
        rows = await self._rows("SELECT SCHEMA_NAME FROM EXA_ALL_SCHEMAS ORDER BY SCHEMA_NAME")
        return [r["schema_name"] for r in rows if r["schema_name"] not in SYSTEM_SCHEMAS]

    def _schema_of(self, schema: str | None) -> str:
        s = fold_ident(schema) if schema else self._schema
        validate_identifier(s, "schema name")
        return s

    async def list_tables(self, schema: str | None = None) -> list[dict[str, str]]:
        """Tables in ``schema`` with the quoted ``"SCHEMA"."TABLE"`` form."""
        s = self._schema_of(schema)
        rows = await self._rows(
            "SELECT TABLE_NAME FROM EXA_ALL_TABLES WHERE TABLE_SCHEMA = ? ORDER BY TABLE_NAME", [s],
        )
        return [
            {"name": r["table_name"], "schema": s,
             "fully_qualified": f"{quote_ident(s)}.{quote_ident(r['table_name'])}",
             "table_type": "TABLE"}
            for r in rows
        ]

    async def list_views(self, schema: str | None = None) -> list[dict[str, str]]:
        """Views in ``schema``."""
        s = self._schema_of(schema)
        rows = await self._rows(
            "SELECT VIEW_NAME FROM EXA_ALL_VIEWS WHERE VIEW_SCHEMA = ? ORDER BY VIEW_NAME", [s],
        )
        return [
            {"name": r["view_name"], "schema": s,
             "fully_qualified": f"{quote_ident(s)}.{quote_ident(r['view_name'])}",
             "table_type": "VIEW"}
            for r in rows
        ]

    def _resolve(self, table: str, schema: str | None) -> tuple[str, str]:
        validate_identifier(table, "table name")
        return fold_ident(table), self._schema_of(schema)

    async def _constraint_columns(self, table: str, schema: str) -> list[dict[str, Any]]:
        return await self._rows(
            "SELECT CONSTRAINT_NAME, CONSTRAINT_TYPE, COLUMN_NAME, REFERENCED_SCHEMA, "
            "REFERENCED_TABLE, REFERENCED_COLUMN FROM EXA_ALL_CONSTRAINT_COLUMNS "
            "WHERE CONSTRAINT_SCHEMA = ? AND CONSTRAINT_TABLE = ? "
            "AND CONSTRAINT_TYPE IN ('PRIMARY KEY', 'FOREIGN KEY') "
            "ORDER BY CONSTRAINT_NAME, ORDINAL_POSITION",
            [schema, table],
        )

    async def describe_table(self, table: str, schema: str | None = None) -> SchemaResponse:
        """Columns with types, nullability, defaults, primary and foreign keys."""
        t, s = self._resolve(table, schema)
        cols = await self._rows(
            "SELECT COLUMN_NAME, COLUMN_TYPE, COLUMN_IS_NULLABLE, COLUMN_DEFAULT, COLUMN_COMMENT, "
            "COLUMN_OBJECT_TYPE FROM EXA_ALL_COLUMNS WHERE COLUMN_SCHEMA = ? AND COLUMN_TABLE = ? "
            "ORDER BY COLUMN_ORDINAL_POSITION",
            [s, t],
        )
        cons = await self._constraint_columns(t, s)
        pk_cols = {c["column_name"] for c in cons if c["constraint_type"] == "PRIMARY KEY"}
        fk_by_col = {c["column_name"]: f"{c['referenced_table']}.{c['referenced_column']}"
                     for c in cons if c["constraint_type"] == "FOREIGN KEY"}
        count = await self._rows(
            "SELECT TABLE_ROW_COUNT FROM EXA_ALL_TABLES WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?",
            [s, t],
        )
        columns = []
        for c in cols:
            native = str(c["column_type"] or "")
            base = native.lower().split("(")[0].strip()
            columns.append(ColumnInfo(
                name=c["column_name"],
                data_type=normalize_type(_TYPE_ALIASES.get(base, native)),
                native_type=native,
                nullable=c["column_is_nullable"] is not False and c["column_is_nullable"] != "FALSE",
                primary_key=c["column_name"] in pk_cols,
                foreign_key=fk_by_col.get(c["column_name"]),
                default_value=c["column_default"], description=c["column_comment"],
            ))
        kind = str(cols[0]["column_object_type"]) if cols else "TABLE"
        return SchemaResponse(
            name=t, database_type=self.database_type, columns=columns,
            row_count=int(count[0]["table_row_count"]) if count and count[0]["table_row_count"] is not None else None,
            table_type="VIEW" if kind == "VIEW" else "TABLE",
        )

    async def get_constraints(self, table: str, schema: str | None = None) -> list[ConstraintInfo]:
        """Primary-key and foreign-key constraints (Exasol has no unique or check constraints)."""
        t, s = self._resolve(table, schema)
        out: dict[str, ConstraintInfo] = {}
        for c in await self._constraint_columns(t, s):
            fk = c["constraint_type"] == "FOREIGN KEY"
            info = out.setdefault(c["constraint_name"], ConstraintInfo(
                name=c["constraint_name"], table=t,
                kind=CONSTRAINT_FOREIGN_KEY if fk else CONSTRAINT_PRIMARY_KEY,
                referenced_table=f"{c['referenced_schema']}.{c['referenced_table']}" if fk else None,
            ))
            info.columns.append(c["column_name"])
            if fk:
                info.referenced_columns.append(c["referenced_column"])
        return list(out.values())

    async def get_table_stats(self, table: str, schema: str | None = None) -> TableStats:
        """Row count plus raw and in-memory size (``EXA_ALL_OBJECT_SIZES``)."""
        t, s = self._resolve(table, schema)
        rows = await self._rows(
            "SELECT t.TABLE_ROW_COUNT, o.RAW_OBJECT_SIZE, o.MEM_OBJECT_SIZE, o.CREATED, "
            "o.LAST_COMMIT FROM EXA_ALL_TABLES t LEFT JOIN EXA_ALL_OBJECT_SIZES o "
            "ON o.ROOT_NAME = t.TABLE_SCHEMA AND o.OBJECT_NAME = t.TABLE_NAME "
            "AND o.OBJECT_TYPE = 'TABLE' WHERE t.TABLE_SCHEMA = ? AND t.TABLE_NAME = ?",
            [s, t],
        )
        if not rows:
            return TableStats(name=t)
        r = rows[0]
        size = int(r["mem_object_size"]) if r["mem_object_size"] is not None else None
        return TableStats(
            name=t, row_count=int(r["table_row_count"]) if r["table_row_count"] is not None else None,
            total_size=_fmt_bytes(size) if size is not None else None, total_size_bytes=size,
            last_modified=str(r["last_commit"]) if r["last_commit"] else None,
            extra={"raw_size_bytes": r["raw_object_size"]},
        )

    async def get_database_stats(self) -> DatabaseStats:
        """Version, table count, in-memory data size and sessions."""
        version = await self.get_version()
        tables = await self._rows(
            "SELECT COUNT(*) AS N FROM EXA_ALL_TABLES",
        )
        size = await self._rows(
            "SELECT SUM(MEM_OBJECT_SIZE) AS B FROM EXA_ALL_OBJECT_SIZES WHERE OBJECT_TYPE = 'TABLE'",
        )
        sessions = await self._rows("SELECT COUNT(*) AS N FROM EXA_ALL_SESSIONS")
        b = int(size[0]["b"]) if size and size[0]["b"] is not None else None
        return DatabaseStats(
            database_name=str(self.config.get("database") or "EXASOL"),
            database_type=self.database_type, version=version,
            total_size=_fmt_bytes(b) if b is not None else None, total_size_bytes=b,
            table_count=int(tables[0]["n"]) if tables else 0,
            active_connections=int(sessions[0]["n"]) if sessions else None,
        )

    async def get_running_queries(self) -> list[RunningQuery]:
        """Sessions executing a statement now (``EXA_ALL_SESSIONS``)."""
        rows = await self._rows(
            "SELECT SESSION_ID, USER_NAME, STATUS, COMMAND_NAME, DURATION, SQL_TEXT, SCOPE_SCHEMA "
            "FROM EXA_ALL_SESSIONS WHERE STATUS <> 'IDLE' AND SESSION_ID <> CURRENT_SESSION",
        )
        out = []
        for r in rows:
            # DURATION is "HHH:MI:SS".
            ms = 0.0
            try:
                h, m, sec = str(r["duration"] or "0:0:0").split(":")
                ms = (int(h) * 3600 + int(m) * 60 + int(sec)) * 1000.0
            except ValueError:
                logger.warning("[exasol] unexpected DURATION %r", r["duration"])
            out.append(RunningQuery(
                pid=str(r["session_id"]), query=str(r["sql_text"] or "")[:500],
                state=str(r["status"] or "active").lower(), duration_ms=ms,
                user=r["user_name"], database=r["scope_schema"],
            ))
        return out

    async def get_slow_queries(self, limit: int = 10) -> list[SlowQuery]:
        """Slowest audited statements (``EXA_DBA_AUDIT_SQL``; needs auditing and DBA views)."""
        n = max(1, min(int(limit), 1000))
        rows = await self._rows(
            "SELECT SQL_TEXT, DURATION, ROW_COUNT, COMMAND_NAME FROM EXA_STATISTICS.EXA_DBA_AUDIT_SQL "
            f"WHERE DURATION IS NOT NULL ORDER BY DURATION DESC LIMIT {n}",
        )
        return [
            SlowQuery(query=str(r["sql_text"] or "")[:500], calls=1,
                      avg_time_ms=float(r["duration"] or 0) * 1000.0,
                      total_time_ms=float(r["duration"] or 0) * 1000.0,
                      rows_returned=r["row_count"])
            for r in rows
        ]

    async def introspect_scope(self) -> dict:
        """The database and its schemas, for the scope picker."""
        databases: list[dict[str, Any]] = []
        try:
            schemas = await self.list_schemas()
            databases.append({"name": str(self.config.get("database") or "EXASOL"),
                              "schema_count": len(schemas), "table_count": 0, "schemas": schemas})
        except Exception as e:  # noqa: BLE001 — scope discovery must not break connect
            logger.warning("[exasol] introspect_scope failed: %s", e, exc_info=True)
        return {"databases": databases, "objects": []}

    # ------------------------------------------------------------------
    # Query execution
    # ------------------------------------------------------------------

    def enforce_read_only(self, query: str) -> None:
        """Raise ``ReadOnlyViolationError`` unless ``query`` is one Exasol read."""
        raise_if_not_read_only(query)

    @staticmethod
    def _paged_sql(
        checked: ExasolStatement, max_rows: int | None, order_by: str | None,
        direction: str, offset: int,
    ) -> str:
        body = checked.body
        if order_by or offset:
            clauses = f" ORDER BY {quote_ident(order_by)} {direction}" if order_by else ""
            # Exasol's OFFSET only comes with a LIMIT.
            cap = int(max_rows) + 1 if max_rows else 2**62
            clauses += f" LIMIT {cap}"
            if offset:
                clauses += f" OFFSET {int(offset)}"
            return f"SELECT * FROM (\n{body}\n) AS DQ{clauses}"
        if (
            max_rows and not checked.has_row_limit
            and isinstance(checked.statement.root, (exp.Select, exp.SetOperation))
        ):
            return f"{body}\nLIMIT {int(max_rows) + 1}"
        return body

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
        """Run one read-only statement; page / sort / cap it in Exasol's spelling."""
        if not isinstance(query, str):
            raise ValueError("Exasol requires a SQL query string")
        checked = enforce_exasol_read_only(query)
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
            raise ValueError("Exasol requires a SQL query string")
        checked = enforce_exasol_read_only(query)
        rows = await self._rows(f"SELECT COUNT(*) AS N FROM (\n{checked.body}\n) AS DQ")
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
        return f"CAST({expr} AS VARCHAR(2000))"

    async def _get_columns(self, table: str, schema: str) -> list[dict[str, str]]:
        rows = await self._rows(
            "SELECT COLUMN_NAME, COLUMN_TYPE FROM EXA_ALL_COLUMNS WHERE COLUMN_SCHEMA = ? "
            "AND COLUMN_TABLE = ? ORDER BY COLUMN_ORDINAL_POSITION",
            [fold_ident(schema), fold_ident(table)],
        )
        return [{"column_name": r["column_name"], "data_type": _stats_type(r["column_type"])}
                for r in rows]

    async def _execute_stats_query(
        self, query: str, params: list | None = None,
    ) -> list[dict[str, Any]]:
        # VALUE is a reserved word in Exasol; the shared top-N composer uses
        # it as a bare alias, so quote it here.
        query = query.replace(" AS value, ", ' AS "value", ')
        # ROW_COUNT is reserved in several engines (Firebird refused it live);
        # quoting the alias is harmless here and removes the risk.
        query = query.replace(" AS row_count,", ' AS "row_count",')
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
            enforce_exasol_read_only(
                f"SELECT 1 FROM {quote_ident(s)}.{quote_ident(t)} WHERE ({where_clause})"
            )
        return await super().analyze_column(
            table=t, column=column, where_clause=where_clause, top_n=top_n, schema=s,
        )

    def classify_result_columns(self, columns: list, rows: list):
        """Chart-axis classification: the SQL-family default."""
        return classify_result_columns_sql(columns, rows)


__all__ = ["ExasolConnector", "fold_ident", "quote_ident"]
