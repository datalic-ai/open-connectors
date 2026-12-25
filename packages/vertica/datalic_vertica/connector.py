"""Vertica connector — wraps ``vertica-python`` behind datalic-db-core's interfaces.

Catalog reads use ``v_catalog``; statistics and monitoring use
``v_monitor``. Vertica has no indexes — it stores tables as *projections*
(sorted, segmented copies), which ``get_indexes`` reports with
``index_type="projection"``.

Everything the agent or a caller writes goes through the read-only guard
(``read_guard.py``) and then runs in a read-only session whose transaction
is always rolled back.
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
from datalic_db_core.security import validate_identifier

from datalic_vertica.authoring import AUTHORING_GUIDANCE
from datalic_vertica.read_guard import (
    VerticaStatement,
    enforce_vertica_read_only,
    raise_if_not_read_only,
)
from datalic_vertica.session import open_session

logger = logging.getLogger(__name__)

#: Schemas owned by Vertica itself, hidden from the navigator.
SYSTEM_SCHEMAS = frozenset({"v_catalog", "v_monitor", "v_internal", "v_func", "v_txtindex"})

_CONSTRAINT_KINDS = {
    "p": CONSTRAINT_PRIMARY_KEY, "u": CONSTRAINT_UNIQUE, "f": CONSTRAINT_FOREIGN_KEY,
    "c": CONSTRAINT_CHECK,
}

# Vertica type names → names db-core's type normaliser and stats mixin know.
_TYPE_ALIASES = {
    "long varchar": "varchar",
    "long varbinary": "varbinary",
    "timestamptz": "timestamp with time zone",
    "timetz": "time",
}

_DIRECTIONS = ("asc", "desc")


def _direction(order_dir: str | None) -> str:
    direction = (order_dir or "asc").lower()
    if direction not in _DIRECTIONS:
        raise ValueError(f"unknown sort direction: {order_dir!r} (expected 'asc' or 'desc')")
    return direction.upper()


def quote_ident(name: str) -> str:
    """Vertica delimited identifier: ``"name"``."""
    validate_identifier(name, "identifier")
    return '"' + name.replace('"', '""') + '"'


def _stats_type(data_type: str) -> str:
    base = (data_type or "").strip().lower().split("(")[0].strip()
    return _TYPE_ALIASES.get(base, base)


def _fmt_bytes(n: float) -> str:
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if n < 1024:
            return f"{n:.1f} {unit}" if n != int(n) else f"{int(n)} {unit}"
        n /= 1024
    return f"{n:.1f} PB"


class VerticaConnector(BaseSQLColumnStatsMixin):
    """Vertica — read-only by construction."""

    database_type = "vertica"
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
        self._schema = config.get("schema") or "public"

    # ------------------------------------------------------------------
    # Connection
    # ------------------------------------------------------------------

    def _pool(self) -> ThreadPoolExecutor:
        # One worker thread per connector: the connection is used from one
        # thread only, and statements on it run one at a time.
        if self._executor is None:
            self._executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix="datalic-vertica")
        return self._executor

    async def connect(self) -> None:
        """Open the connection (read-only session) if it is not open yet."""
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
                logger.warning("[vertica] close failed: %s", e, exc_info=True)
        if self._executor is not None:
            self._executor.shutdown(wait=False)
            self._executor = None

    async def test_connection(self) -> bool:
        """Return True when a trivial query round-trips."""
        try:
            await self._query("SELECT 1")
            return True
        except Exception as e:  # noqa: BLE001 — the answer is the boolean
            logger.warning("[vertica] test_connection failed: %s", e, exc_info=True)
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
                logger.warning("[vertica] rollback after statement failed: %s", e, exc_info=True)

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
        rows = await self._rows("SELECT VERSION() AS v")
        return str(rows[0]["v"]) if rows else "Vertica"

    async def list_databases(self) -> list[str]:
        """The database this connection is attached to."""
        rows = await self._rows("SELECT CURRENT_DATABASE() AS name")
        return [str(rows[0]["name"])] if rows else []

    async def list_schemas(self) -> list[str]:
        """User schemas (Vertica's own catalog schemas hidden)."""
        rows = await self._rows(
            "SELECT schema_name FROM v_catalog.schemata WHERE NOT is_system_schema "
            "ORDER BY schema_name",
        )
        return [r["schema_name"] for r in rows if r["schema_name"].lower() not in SYSTEM_SCHEMAS]

    def _schema_of(self, schema: str | None) -> str:
        s = schema or self._schema
        validate_identifier(s, "schema name")
        return s

    async def list_tables(self, schema: str | None = None) -> list[dict[str, str]]:
        """Tables in ``schema`` with the quoted ``"schema"."table"`` form."""
        s = self._schema_of(schema)
        rows = await self._rows(
            "SELECT table_schema, table_name FROM v_catalog.tables "
            "WHERE LOWER(table_schema) = LOWER(?) ORDER BY table_name",
            [s],
        )
        return [
            {"name": r["table_name"], "schema": r["table_schema"],
             "fully_qualified": f"{quote_ident(r['table_schema'])}.{quote_ident(r['table_name'])}",
             "table_type": "TABLE"}
            for r in rows
        ]

    async def list_views(self, schema: str | None = None) -> list[dict[str, str]]:
        """Views in ``schema``."""
        s = self._schema_of(schema)
        rows = await self._rows(
            "SELECT table_schema, table_name FROM v_catalog.views "
            "WHERE LOWER(table_schema) = LOWER(?) ORDER BY table_name",
            [s],
        )
        return [
            {"name": r["table_name"], "schema": r["table_schema"],
             "fully_qualified": f"{quote_ident(r['table_schema'])}.{quote_ident(r['table_name'])}",
             "table_type": "VIEW"}
            for r in rows
        ]

    def _resolve(self, table: str, schema: str | None) -> tuple[str, str]:
        validate_identifier(table, "table name")
        return table, self._schema_of(schema)

    async def _constraint_columns(self, table: str, schema: str) -> list[dict[str, Any]]:
        return await self._rows(
            "SELECT constraint_name, constraint_type, column_name, reference_table_schema, "
            "reference_table_name, reference_column_name FROM v_catalog.constraint_columns "
            "WHERE LOWER(table_schema) = LOWER(?) AND LOWER(table_name) = LOWER(?) "
            "ORDER BY constraint_name",
            [schema, table],
        )

    async def describe_table(self, table: str, schema: str | None = None) -> SchemaResponse:
        """Columns with types, nullability, defaults, primary and foreign keys."""
        t, s = self._resolve(table, schema)
        cols = await self._rows(
            "SELECT column_name, data_type, is_nullable, column_default, ordinal_position "
            "FROM v_catalog.columns WHERE LOWER(table_schema) = LOWER(?) "
            "AND LOWER(table_name) = LOWER(?) "
            "UNION ALL SELECT column_name, data_type, TRUE, NULL, ordinal_position "
            "FROM v_catalog.view_columns WHERE LOWER(table_schema) = LOWER(?) "
            "AND LOWER(table_name) = LOWER(?) ORDER BY ordinal_position",
            [s, t, s, t],
        )
        cons = await self._constraint_columns(t, s)
        pk_cols = {c["column_name"] for c in cons if c["constraint_type"] == "p"}
        fk_by_col = {
            c["column_name"]: f"{c['reference_table_name']}.{c['reference_column_name']}"
            for c in cons if c["constraint_type"] == "f"
        }
        is_view = await self._rows(
            "SELECT COUNT(*) AS n FROM v_catalog.views WHERE LOWER(table_schema) = LOWER(?) "
            "AND LOWER(table_name) = LOWER(?)",
            [s, t],
        )
        columns = [
            ColumnInfo(
                name=c["column_name"],
                data_type=normalize_type(_TYPE_ALIASES.get(_stats_type(c["data_type"]), c["data_type"])),
                native_type=c["data_type"], nullable=bool(c["is_nullable"]),
                primary_key=c["column_name"] in pk_cols,
                foreign_key=fk_by_col.get(c["column_name"]),
                default_value=c["column_default"],
            )
            for c in cols
        ]
        return SchemaResponse(
            name=t, database_type=self.database_type, columns=columns,
            table_type="VIEW" if is_view and int(is_view[0]["n"]) else "TABLE",
        )

    async def get_constraints(self, table: str, schema: str | None = None) -> list[ConstraintInfo]:
        """Primary-key, unique, foreign-key and check constraints."""
        t, s = self._resolve(table, schema)
        out: dict[str, ConstraintInfo] = {}
        for c in await self._constraint_columns(t, s):
            kind = _CONSTRAINT_KINDS.get(c["constraint_type"])
            if kind is None or kind == CONSTRAINT_CHECK:
                continue
            info = out.setdefault(c["constraint_name"], ConstraintInfo(
                name=c["constraint_name"], kind=kind, table=t,
                referenced_table=(f"{c['reference_table_schema']}.{c['reference_table_name']}"
                                  if kind == CONSTRAINT_FOREIGN_KEY else None),
            ))
            info.columns.append(c["column_name"])
            if kind == CONSTRAINT_FOREIGN_KEY:
                info.referenced_columns.append(c["reference_column_name"])
        checks = await self._rows(
            "SELECT tc.constraint_name, tc.predicate FROM v_catalog.table_constraints tc "
            "JOIN v_catalog.tables t ON t.table_id = tc.table_id "
            "WHERE tc.constraint_type = 'c' AND LOWER(t.table_schema) = LOWER(?) "
            "AND LOWER(t.table_name) = LOWER(?)",
            [s, t],
        )
        for c in checks:
            out[c["constraint_name"]] = ConstraintInfo(
                name=c["constraint_name"], kind=CONSTRAINT_CHECK, table=t, check_clause=c["predicate"],
            )
        return list(out.values())

    async def get_indexes(self, table: str, schema: str | None = None) -> list[IndexInfo]:
        """Projections of ``table`` (Vertica's physical access paths) with their sort columns."""
        t, s = self._resolve(table, schema)
        rows = await self._rows(
            "SELECT p.projection_name, p.is_super_projection, pc.table_column_name, pc.sort_position "
            "FROM v_catalog.projections p JOIN v_catalog.projection_columns pc "
            "ON pc.projection_id = p.projection_id "
            "WHERE LOWER(p.anchor_table_name) = LOWER(?) AND LOWER(p.projection_schema) = LOWER(?) "
            "AND pc.sort_position IS NOT NULL ORDER BY p.projection_name, pc.sort_position",
            [t, s],
        )
        out: dict[str, IndexInfo] = {}
        for r in rows:
            idx = out.setdefault(r["projection_name"], IndexInfo(
                name=r["projection_name"], table=t, index_type="projection",
                primary=bool(r["is_super_projection"]),
            ))
            idx.columns.append(r["table_column_name"])
        return list(out.values())

    async def get_table_stats(self, table: str, schema: str | None = None) -> TableStats:
        """Row count and storage from ``v_monitor.projection_storage``."""
        t, s = self._resolve(table, schema)
        rows = await self._rows(
            "SELECT projection_name, SUM(row_count) AS rc, SUM(used_bytes) AS ub "
            "FROM v_monitor.projection_storage WHERE LOWER(anchor_table_schema) = LOWER(?) "
            "AND LOWER(anchor_table_name) = LOWER(?) GROUP BY projection_name",
            [s, t],
        )
        if not rows:
            return TableStats(name=t)
        # Every super projection holds every row; storage is the sum of all copies.
        count = max(int(r["rc"] or 0) for r in rows)
        size = sum(int(r["ub"] or 0) for r in rows)
        return TableStats(name=t, row_count=count, total_size=_fmt_bytes(size),
                          total_size_bytes=size, extra={"projections": len(rows)})

    async def get_database_stats(self) -> DatabaseStats:
        """Database name, version, storage used, table count and sessions."""
        version = await self.get_version()
        names = await self.list_databases()
        tables = await self._rows(
            "SELECT COUNT(*) AS n FROM v_catalog.tables WHERE NOT is_system_table",
        )
        size = await self._rows("SELECT SUM(used_bytes) AS b FROM v_monitor.projection_storage")
        sessions = await self._rows("SELECT COUNT(*) AS n FROM v_monitor.sessions")
        size_bytes = int(size[0]["b"]) if size and size[0]["b"] is not None else None
        return DatabaseStats(
            database_name=names[0] if names else str(self.config.get("database", "")),
            database_type=self.database_type, version=version,
            total_size=_fmt_bytes(size_bytes) if size_bytes is not None else None,
            total_size_bytes=size_bytes,
            table_count=int(tables[0]["n"]) if tables else 0,
            active_connections=int(sessions[0]["n"]) if sessions else None,
        )

    async def get_running_queries(self) -> list[RunningQuery]:
        """Statements executing now (``v_monitor.sessions``)."""
        rows = await self._rows(
            "SELECT session_id, user_name, current_statement, "
            "DATEDIFF('millisecond', statement_start, CLOCK_TIMESTAMP()) AS ms "
            "FROM v_monitor.sessions WHERE statement_id IS NOT NULL "
            "AND session_id <> CURRENT_SESSION() ORDER BY statement_start",
        )
        return [
            RunningQuery(pid=str(r["session_id"]), query=str(r["current_statement"] or "")[:500],
                         state="active", duration_ms=float(r["ms"] or 0), user=r["user_name"])
            for r in rows
        ]

    async def get_slow_queries(self, limit: int = 10) -> list[SlowQuery]:
        """Slowest recent requests (``v_monitor.query_requests``)."""
        n = max(1, min(int(limit), 1000))
        rows = await self._rows(
            "SELECT request, request_duration_ms, user_name, processed_row_count "
            "FROM v_monitor.query_requests WHERE request_duration_ms IS NOT NULL "
            f"ORDER BY request_duration_ms DESC LIMIT {n}",
        )
        return [
            SlowQuery(query=str(r["request"] or "")[:500], calls=1,
                      avg_time_ms=float(r["request_duration_ms"] or 0),
                      total_time_ms=float(r["request_duration_ms"] or 0),
                      rows_returned=r["processed_row_count"], user=r["user_name"])
            for r in rows
        ]

    async def explain(self, query: str | dict | list, analyze: bool = False) -> ExplainResult:
        """Vertica's ``EXPLAIN`` plan — the query is planned, not executed."""
        if analyze:
            raise ValueError("Vertica EXPLAIN does not execute; analyze=True is not supported")
        if not isinstance(query, str):
            raise ValueError("Vertica requires a SQL query string")
        checked = enforce_vertica_read_only(query)
        _, rows = await self._query(f"EXPLAIN {checked.body}")
        return ExplainResult(plan_text="\n".join(str(r[0]) for r in rows))

    async def introspect_scope(self) -> dict:
        """The attached database and its schemas, for the scope picker."""
        databases: list[dict[str, Any]] = []
        try:
            names = await self.list_databases()
            schemas = await self.list_schemas()
            for name in names:
                databases.append({"name": name, "schema_count": len(schemas), "table_count": 0,
                                  "schemas": schemas})
        except Exception as e:  # noqa: BLE001 — scope discovery must not break connect
            logger.warning("[vertica] introspect_scope failed: %s", e, exc_info=True)
        return {"databases": databases, "objects": []}

    # ------------------------------------------------------------------
    # Query execution
    # ------------------------------------------------------------------

    def enforce_read_only(self, query: str) -> None:
        """Raise ``ReadOnlyViolationError`` unless ``query`` is one Vertica read."""
        raise_if_not_read_only(query)

    @staticmethod
    def _paged_sql(
        checked: VerticaStatement, max_rows: int | None, order_by: str | None,
        direction: str, offset: int,
    ) -> str:
        body = checked.body
        if order_by or offset:
            clauses = f" ORDER BY {quote_ident(order_by)} {direction}" if order_by else ""
            if max_rows:
                clauses += f" LIMIT {int(max_rows) + 1}"
            clauses += f" OFFSET {int(offset)}"
            return f"SELECT * FROM (\n{body}\n) AS dq{clauses}"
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
        """Run one read-only statement; page / sort / cap it in Vertica's spelling."""
        if not isinstance(query, str):
            raise ValueError("Vertica requires a SQL query string")
        checked = enforce_vertica_read_only(query)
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
        rows = await self._rows(f"SELECT COUNT(*) AS n FROM {quote_ident(s)}.{quote_ident(t)}")
        return int(rows[0]["n"]) if rows else 0

    async def count_query(self, query: str | dict | list) -> int:
        """Exact row count of an arbitrary read query's result."""
        if not isinstance(query, str):
            raise ValueError("Vertica requires a SQL query string")
        checked = enforce_vertica_read_only(query)
        rows = await self._rows(f"SELECT COUNT(*) AS n FROM (\n{checked.body}\n) AS dq")
        return int(rows[0]["n"]) if rows else 0

    # ------------------------------------------------------------------
    # Column profiling (BaseSQLColumnStatsMixin hooks)
    # ------------------------------------------------------------------

    def _get_schema(self) -> str:
        return self._schema

    def _quote(self, identifier: str) -> str:
        return quote_ident(identifier)

    def _avg_expression(self, col: str) -> str:
        return f"AVG({col}::FLOAT)"

    def _stddev_expression(self, col: str) -> str:
        return f"STDDEV_SAMP({col})"

    def _cast_to_varchar(self, expr: str) -> str:
        return f"({expr})::VARCHAR"

    async def _get_columns(self, table: str, schema: str) -> list[dict[str, str]]:
        rows = await self._rows(
            "SELECT column_name, data_type FROM v_catalog.columns "
            "WHERE LOWER(table_schema) = LOWER(?) AND LOWER(table_name) = LOWER(?) "
            "ORDER BY ordinal_position",
            [schema, table],
        )
        return [{"column_name": r["column_name"], "data_type": _stats_type(r["data_type"])}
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
            enforce_vertica_read_only(
                f"SELECT 1 FROM {quote_ident(s)}.{quote_ident(t)} WHERE ({where_clause})"
            )
        return await super().analyze_column(
            table=t, column=column, where_clause=where_clause, top_n=top_n, schema=s,
        )

    def classify_result_columns(self, columns: list, rows: list):
        """Chart-axis classification: the SQL-family default."""
        return classify_result_columns_sql(columns, rows)


__all__ = ["VerticaConnector", "quote_ident"]
