"""IBM Db2 (LUW) connector — wraps ``ibm_db`` behind datalic-db-core's interfaces.

Catalog reads use ``SYSCAT.*``; monitoring uses the ``MON_GET_*`` table
functions. Everything the agent or a caller writes goes through the
read-only guard (``read_guard.py``) and then runs inside a transaction
that is always rolled back.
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

from datalic_db2.authoring import AUTHORING_GUIDANCE
from datalic_db2.read_guard import (
    Db2Statement,
    enforce_db2_read_only,
    raise_if_not_read_only,
)
from datalic_db2.session import open_session

logger = logging.getLogger(__name__)

#: Schemas owned by Db2 itself, hidden from the navigator.
SYSTEM_SCHEMA_PREFIXES = ("SYS",)
SYSTEM_SCHEMAS = frozenset({"NULLID", "SQLJ"})

#: SYSCAT.TABLES.TYPE codes listed as tables / views.
_TABLE_TYPES = ("T", "S", "G", "U", "N", "A")
_VIEW_TYPES = ("V", "W")
_TABLE_TYPE_LABELS = {
    "T": "TABLE", "S": "MATERIALIZED QUERY TABLE", "G": "GLOBAL TEMPORARY TABLE",
    "U": "TYPED TABLE", "N": "NICKNAME", "A": "ALIAS", "V": "VIEW", "W": "TYPED VIEW",
}

# Db2 type names → names db-core's type normaliser and stats mixin know.
_TYPE_ALIASES = {
    "decfloat": "decimal",
    "character": "char",
    "graphic": "char",
    "vargraphic": "varchar",
    "long varchar": "varchar",
    "dbclob": "clob",
    "xml": "text",
}

_DIRECTIONS = ("asc", "desc")


def _is_query(root: Any) -> bool:
    """True for a SELECT / set operation — the statements a row cap can follow."""
    return isinstance(root, (exp.Select, exp.SetOperation))


def _direction(order_dir: str | None) -> str:
    direction = (order_dir or "asc").lower()
    if direction not in _DIRECTIONS:
        raise ValueError(f"unknown sort direction: {order_dir!r} (expected 'asc' or 'desc')")
    return direction.upper()


def quote_ident(name: str) -> str:
    """Db2 delimited identifier: ``"name"`` with embedded quotes doubled."""
    validate_identifier(name, "identifier")
    return '"' + name.replace('"', '""') + '"'


def fold_ident(name: str) -> str:
    """Catalog spelling of a user-typed name.

    Db2 stores unquoted identifiers in upper case. A plain lower-case name
    (``orders``) is what a user means by ``ORDERS``; a mixed-case or quoted
    spelling is taken as-is.
    """
    if name and name == name.lower() and name.replace("_", "").isalnum():
        return name.upper()
    return name


def _stats_type(type_name: str) -> str:
    base = (type_name or "").strip().lower()
    return _TYPE_ALIASES.get(base, base)


def _native_type(type_name: str, length: Any, scale: Any) -> str:
    t = (type_name or "").strip().upper()
    if t in ("VARCHAR", "CHARACTER", "CHAR", "GRAPHIC", "VARGRAPHIC", "BINARY", "VARBINARY"):
        return f"{t}({length})" if length else t
    if t in ("DECIMAL", "NUMERIC") and length is not None:
        return f"{t}({length},{scale or 0})"
    return t


def _fmt_bytes(n: float) -> str:
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if n < 1024:
            return f"{n:.1f} {unit}" if n != int(n) else f"{int(n)} {unit}"
        n /= 1024
    return f"{n:.1f} PB"


class Db2Connector(BaseSQLColumnStatsMixin):
    """IBM Db2 for Linux, UNIX and Windows — read-only by construction."""

    database_type = "db2"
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
        self._schema = fold_ident(config.get("schema") or config.get("current_schema") or user)

    # ------------------------------------------------------------------
    # Connection
    # ------------------------------------------------------------------

    def _pool(self) -> ThreadPoolExecutor:
        # One worker thread per connector: a DB-API connection is used from
        # one thread only, and statements on it run one at a time.
        if self._executor is None:
            self._executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix="datalic-db2")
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
                logger.warning("[db2] close failed: %s", e, exc_info=True)
        if self._executor is not None:
            self._executor.shutdown(wait=False)
            self._executor = None

    async def test_connection(self) -> bool:
        """Return True when a trivial query round-trips."""
        try:
            await self._query("SELECT 1 FROM SYSIBM.SYSDUMMY1")
            return True
        except Exception as e:  # noqa: BLE001 — the answer is the boolean
            logger.warning("[db2] test_connection failed: %s", e, exc_info=True)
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
                logger.warning("[db2] rollback after statement failed: %s", e, exc_info=True)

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
        rows = await self._rows("SELECT SERVICE_LEVEL FROM SYSIBMADM.ENV_INST_INFO")
        return f"Db2 {rows[0]['service_level']}" if rows else "Db2"

    async def list_databases(self) -> list[str]:
        """The database this connection is attached to (Db2 connects per database)."""
        rows = await self._rows("SELECT CURRENT SERVER AS name FROM SYSIBM.SYSDUMMY1")
        return [str(rows[0]["name"]).strip()] if rows else []

    async def list_schemas(self) -> list[str]:
        """User schemas (Db2's own SYS* schemas hidden)."""
        rows = await self._rows("SELECT SCHEMANAME FROM SYSCAT.SCHEMATA ORDER BY SCHEMANAME")
        out = []
        for r in rows:
            name = str(r["schemaname"]).strip()
            if name in SYSTEM_SCHEMAS or name.startswith(SYSTEM_SCHEMA_PREFIXES):
                continue
            out.append(name)
        return out

    async def _list_objects(self, schema: str | None, types: tuple[str, ...]) -> list[dict[str, str]]:
        s = fold_ident(schema) if schema else self._schema
        validate_identifier(s, "schema name")
        marks = ", ".join("?" for _ in types)
        rows = await self._rows(
            f"SELECT TABNAME, TYPE FROM SYSCAT.TABLES WHERE TABSCHEMA = ? AND TYPE IN ({marks}) "
            "ORDER BY TABNAME",
            [s, *types],
        )
        return [
            {
                "name": r["tabname"],
                "schema": s,
                "fully_qualified": f"{quote_ident(s)}.{quote_ident(r['tabname'])}",
                "table_type": _TABLE_TYPE_LABELS.get(str(r["type"]).strip(), "TABLE"),
            }
            for r in rows
        ]

    async def list_tables(self, schema: str | None = None) -> list[dict[str, str]]:
        """Tables (incl. MQTs, nicknames, aliases) with the quoted ``"SCHEMA"."TABLE"`` form."""
        return await self._list_objects(schema, _TABLE_TYPES)

    async def list_views(self, schema: str | None = None) -> list[dict[str, str]]:
        """Views in ``schema``."""
        return await self._list_objects(schema, _VIEW_TYPES)

    def _resolve(self, table: str, schema: str | None) -> tuple[str, str]:
        validate_identifier(table, "table name")
        s = fold_ident(schema) if schema else self._schema
        validate_identifier(s, "schema name")
        return fold_ident(table), s

    async def _foreign_keys(self, table: str, schema: str) -> list[dict[str, Any]]:
        return await self._rows(
            "SELECT r.CONSTNAME, k.COLNAME, r.REFTABSCHEMA, r.REFTABNAME, "
            "pk.COLNAME AS REFCOLNAME, r.UPDATERULE, r.DELETERULE "
            "FROM SYSCAT.REFERENCES r "
            "JOIN SYSCAT.KEYCOLUSE k ON k.CONSTNAME = r.CONSTNAME "
            "AND k.TABSCHEMA = r.TABSCHEMA AND k.TABNAME = r.TABNAME "
            "JOIN SYSCAT.KEYCOLUSE pk ON pk.CONSTNAME = r.REFKEYNAME "
            "AND pk.TABSCHEMA = r.REFTABSCHEMA AND pk.TABNAME = r.REFTABNAME "
            "AND pk.COLSEQ = k.COLSEQ "
            "WHERE r.TABSCHEMA = ? AND r.TABNAME = ? ORDER BY r.CONSTNAME, k.COLSEQ",
            [schema, table],
        )

    async def describe_table(self, table: str, schema: str | None = None) -> SchemaResponse:
        """Columns with types, nullability, defaults, primary and foreign keys."""
        t, s = self._resolve(table, schema)
        cols = await self._rows(
            "SELECT COLNAME, TYPENAME, LENGTH, SCALE, NULLS, DEFAULT, KEYSEQ, REMARKS "
            "FROM SYSCAT.COLUMNS WHERE TABSCHEMA = ? AND TABNAME = ? ORDER BY COLNO",
            [s, t],
        )
        fks = await self._foreign_keys(t, s)
        fk_by_col = {
            r["colname"]: f"{str(r['reftabname']).strip()}.{r['refcolname']}" for r in fks
        }
        meta = await self._rows(
            "SELECT CARD, TYPE FROM SYSCAT.TABLES WHERE TABSCHEMA = ? AND TABNAME = ?", [s, t],
        )
        columns = []
        for r in cols:
            native = _native_type(r["typename"], r["length"], r["scale"])
            columns.append(ColumnInfo(
                name=r["colname"],
                data_type=normalize_type(_TYPE_ALIASES.get(native.lower(), native)),
                native_type=native,
                nullable=str(r["nulls"]).strip() == "Y",
                primary_key=r["keyseq"] is not None,
                foreign_key=fk_by_col.get(r["colname"]),
                default_value=r["default"],
                description=r["remarks"],
            ))
        card = meta[0]["card"] if meta else None
        kind = str(meta[0]["type"]).strip() if meta else "T"
        return SchemaResponse(
            name=t, database_type=self.database_type, columns=columns,
            row_count=int(card) if card is not None and int(card) >= 0 else None,
            table_type="VIEW" if kind in _VIEW_TYPES else "TABLE",
        )

    async def get_constraints(self, table: str, schema: str | None = None) -> list[ConstraintInfo]:
        """Primary-key, unique, foreign-key and check constraints."""
        t, s = self._resolve(table, schema)
        keyed = await self._rows(
            "SELECT c.CONSTNAME, c.TYPE, k.COLNAME FROM SYSCAT.TABCONST c "
            "JOIN SYSCAT.KEYCOLUSE k ON k.CONSTNAME = c.CONSTNAME "
            "AND k.TABSCHEMA = c.TABSCHEMA AND k.TABNAME = c.TABNAME "
            "WHERE c.TABSCHEMA = ? AND c.TABNAME = ? AND c.TYPE IN ('P', 'U') "
            "ORDER BY c.CONSTNAME, k.COLSEQ",
            [s, t],
        )
        out: dict[str, ConstraintInfo] = {}
        for r in keyed:
            kind = CONSTRAINT_PRIMARY_KEY if str(r["type"]).strip() == "P" else CONSTRAINT_UNIQUE
            c = out.setdefault(r["constname"], ConstraintInfo(name=r["constname"], kind=kind, table=t))
            c.columns.append(r["colname"])
        for r in await self._foreign_keys(t, s):
            c = out.setdefault(r["constname"], ConstraintInfo(
                name=r["constname"], kind=CONSTRAINT_FOREIGN_KEY, table=t,
                referenced_table=f"{str(r['reftabschema']).strip()}.{str(r['reftabname']).strip()}",
                on_update=_RULES.get(str(r["updaterule"]).strip()),
                on_delete=_RULES.get(str(r["deleterule"]).strip()),
            ))
            c.columns.append(r["colname"])
            c.referenced_columns.append(r["refcolname"])
        checks = await self._rows(
            "SELECT CONSTNAME, TEXT FROM SYSCAT.CHECKS "
            "WHERE TABSCHEMA = ? AND TABNAME = ? AND TYPE = 'C' ORDER BY CONSTNAME",
            [s, t],
        )
        for r in checks:
            out[r["constname"]] = ConstraintInfo(
                name=r["constname"], kind=CONSTRAINT_CHECK, table=t, check_clause=r["text"],
            )
        return list(out.values())

    async def get_indexes(self, table: str, schema: str | None = None) -> list[IndexInfo]:
        """Indexes with their columns (from ``SYSCAT.INDEXES.COLNAMES``)."""
        t, s = self._resolve(table, schema)
        rows = await self._rows(
            "SELECT INDNAME, UNIQUERULE, INDEXTYPE, COLNAMES FROM SYSCAT.INDEXES "
            "WHERE TABSCHEMA = ? AND TABNAME = ? ORDER BY INDNAME",
            [s, t],
        )
        out = []
        for r in rows:
            rule = str(r["uniquerule"]).strip()
            # COLNAMES is "+COL1-COL2": a sign (asc/desc) before each column.
            raw = str(r["colnames"] or "")
            names, current = [], ""
            for ch in raw:
                if ch in "+-*":
                    if current:
                        names.append(current)
                    current = ""
                else:
                    current += ch
            if current:
                names.append(current)
            out.append(IndexInfo(
                name=r["indname"], table=t, columns=names,
                index_type=str(r["indextype"]).strip().lower(),
                unique=rule in ("U", "P"), primary=rule == "P",
            ))
        return out

    async def get_table_stats(self, table: str, schema: str | None = None) -> TableStats:
        """Row count from catalog statistics plus physical size where visible."""
        t, s = self._resolve(table, schema)
        rows = await self._rows(
            "SELECT CARD, NPAGES, FPAGES, STATS_TIME, ALTER_TIME FROM SYSCAT.TABLES "
            "WHERE TABSCHEMA = ? AND TABNAME = ?",
            [s, t],
        )
        if not rows:
            return TableStats(name=t)
        r = rows[0]
        size_bytes = None
        try:
            size = await self._rows(
                "SELECT DATA_OBJECT_P_SIZE + INDEX_OBJECT_P_SIZE + LONG_OBJECT_P_SIZE "
                "+ LOB_OBJECT_P_SIZE + XML_OBJECT_P_SIZE AS KB "
                "FROM SYSIBMADM.ADMINTABINFO WHERE TABSCHEMA = ? AND TABNAME = ?",
                [s, t],
            )
            if size and size[0]["kb"] is not None:
                size_bytes = int(size[0]["kb"]) * 1024
        except Exception as e:  # noqa: BLE001 — ADMINTABINFO needs extra privileges
            logger.warning("[db2] table size unavailable for %s.%s: %s", s, t, e, exc_info=True)
        card = r["card"]
        return TableStats(
            name=t,
            row_count=int(card) if card is not None and int(card) >= 0 else None,
            total_size=_fmt_bytes(size_bytes) if size_bytes is not None else None,
            total_size_bytes=size_bytes,
            last_modified=str(r["alter_time"]) if r["alter_time"] else None,
            extra={"npages": r["npages"], "fpages": r["fpages"],
                   "stats_time": str(r["stats_time"]) if r["stats_time"] else None},
        )

    async def get_database_stats(self) -> DatabaseStats:
        """Database name, version, table count, used size and active connections."""
        version = await self.get_version()
        names = await self.list_databases()
        tables = await self._rows(
            "SELECT COUNT(*) AS N FROM SYSCAT.TABLES WHERE TYPE = 'T' "
            "AND TABSCHEMA NOT LIKE 'SYS%'",
        )
        size_bytes = None
        active = None
        try:
            size = await self._rows(
                "SELECT SUM(TBSP_USED_SIZE_KB) AS KB FROM SYSIBMADM.TBSP_UTILIZATION",
            )
            if size and size[0]["kb"] is not None:
                size_bytes = int(size[0]["kb"]) * 1024
            conns = await self._rows(
                "SELECT COUNT(*) AS N FROM TABLE(MON_GET_CONNECTION(NULL, -2)) AS c",
            )
            active = int(conns[0]["n"]) if conns else None
        except Exception as e:  # noqa: BLE001 — monitor views need MONITOR authority
            logger.warning("[db2] database size / connection count unavailable: %s", e, exc_info=True)
        return DatabaseStats(
            database_name=names[0] if names else str(self.config.get("database", "")),
            database_type=self.database_type, version=version,
            total_size=_fmt_bytes(size_bytes) if size_bytes is not None else None,
            total_size_bytes=size_bytes,
            table_count=int(tables[0]["n"]) if tables else 0,
            active_connections=active,
        )

    async def get_running_queries(self) -> list[RunningQuery]:
        """Activities currently executing (``MON_GET_ACTIVITY``)."""
        rows = await self._rows(
            "SELECT a.APPLICATION_HANDLE, SUBSTR(a.STMT_TEXT, 1, 500) AS STMT, "
            "a.ACTIVITY_STATE, a.TOTAL_ACT_TIME, c.SESSION_AUTH_ID, c.CURRENT_SERVER "
            "FROM TABLE(MON_GET_ACTIVITY(NULL, -2)) AS a "
            "LEFT JOIN TABLE(MON_GET_CONNECTION(NULL, -2)) AS c "
            "ON c.APPLICATION_HANDLE = a.APPLICATION_HANDLE AND c.MEMBER = a.MEMBER "
            "ORDER BY a.TOTAL_ACT_TIME DESC",
        )
        return [
            RunningQuery(
                pid=str(r["application_handle"]), query=r["stmt"] or "",
                state=str(r["activity_state"] or "active").strip().lower(),
                duration_ms=float(r["total_act_time"] or 0),
                user=(str(r["session_auth_id"]).strip() if r["session_auth_id"] else None),
                database=(str(r["current_server"]).strip() if r["current_server"] else None),
            )
            for r in rows
        ]

    async def get_slow_queries(self, limit: int = 10) -> list[SlowQuery]:
        """Slowest statements in the package cache (``MON_GET_PKG_CACHE_STMT``)."""
        n = max(1, min(int(limit), 1000))
        rows = await self._rows(
            "SELECT SUBSTR(STMT_TEXT, 1, 500) AS STMT, NUM_EXECUTIONS, STMT_EXEC_TIME, "
            "ROWS_READ, ROWS_RETURNED "
            "FROM TABLE(MON_GET_PKG_CACHE_STMT(NULL, NULL, NULL, -2)) AS s "
            "WHERE NUM_EXECUTIONS > 0 "
            f"ORDER BY STMT_EXEC_TIME / NUM_EXECUTIONS DESC FETCH FIRST {n} ROWS ONLY",
        )
        out = []
        for r in rows:
            calls = int(r["num_executions"] or 0)
            total = float(r["stmt_exec_time"] or 0)
            out.append(SlowQuery(
                query=r["stmt"] or "", calls=calls, total_time_ms=total,
                avg_time_ms=total / calls if calls else 0.0,
                rows_examined=r["rows_read"], rows_returned=r["rows_returned"],
            ))
        return out

    async def introspect_scope(self) -> dict:
        """Databases and schemas this connection can see, for the scope picker."""
        databases: list[dict[str, Any]] = []
        try:
            names = await self.list_databases()
            schemas = await self.list_schemas()
            for name in names:
                databases.append({"name": name, "schema_count": len(schemas), "table_count": 0,
                                  "schemas": schemas})
        except Exception as e:  # noqa: BLE001 — scope discovery must not break connect
            logger.warning("[db2] introspect_scope failed: %s", e, exc_info=True)
        return {"databases": databases, "objects": []}

    # ------------------------------------------------------------------
    # Query execution
    # ------------------------------------------------------------------

    def enforce_read_only(self, query: str) -> None:
        """Raise ``ReadOnlyViolationError`` unless ``query`` is one Db2 read."""
        raise_if_not_read_only(query)

    @staticmethod
    def _paged_sql(
        checked: Db2Statement, max_rows: int | None, order_by: str | None,
        direction: str, offset: int,
    ) -> str:
        body, suffix = checked.body, checked.suffix
        if order_by or offset:
            clauses = ""
            if order_by:
                clauses += f" ORDER BY {quote_ident(order_by)} {direction}"
            clauses += f" OFFSET {int(offset)} ROWS"
            if max_rows:
                clauses += f" FETCH NEXT {int(max_rows) + 1} ROWS ONLY"
            return f"SELECT * FROM (\n{body}\n) AS DQ{clauses}{suffix}"
        if max_rows and not checked.has_row_limit and _is_query(checked.statement.root):
            # Append the cap to the statement itself (keeps its ORDER BY);
            # a newline ends any trailing line comment first.
            return f"{body}\nFETCH FIRST {int(max_rows) + 1} ROWS ONLY{suffix}"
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
        """Run one read-only statement; page / sort / cap it in Db2's spelling."""
        if not isinstance(query, str):
            raise ValueError("Db2 requires a SQL query string")
        checked = enforce_db2_read_only(query)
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
            f"SELECT * FROM {quote_ident(s)}.{quote_ident(t)} FETCH FIRST {int(limit)} ROWS ONLY",
            max_rows=limit,
        )

    async def read_rows(
        self, table: str, limit: int, offset: int = 0,
        order_by: str | None = None, order_dir: str = "asc",
    ) -> QueryResponse:
        """Deterministic page of ``table`` (``OFFSET … FETCH NEXT``)."""
        t, s = self._resolve(table, None)
        clause = ""
        if order_by:
            clause = f" ORDER BY {quote_ident(order_by)} {_direction(order_dir)}"
        return await self.execute(
            f"SELECT * FROM {quote_ident(s)}.{quote_ident(t)}{clause} "
            f"OFFSET {int(offset)} ROWS FETCH NEXT {int(limit)} ROWS ONLY",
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
            raise ValueError("Db2 requires a SQL query string")
        checked = enforce_db2_read_only(query)
        rows = await self._rows(f"SELECT COUNT(*) AS N FROM (\n{checked.body}\n) AS DQ{checked.suffix}")
        return int(rows[0]["n"]) if rows else 0

    # ------------------------------------------------------------------
    # Column profiling (BaseSQLColumnStatsMixin hooks)
    # ------------------------------------------------------------------

    def _get_schema(self) -> str:
        return self._schema

    def _quote(self, identifier: str) -> str:
        return quote_ident(identifier)

    def _limit_clause(self, n: int) -> str:
        return f"FETCH FIRST {int(n)} ROWS ONLY"

    def _avg_expression(self, col: str) -> str:
        return f"AVG(CAST({col} AS DOUBLE))"

    def _stddev_expression(self, col: str) -> str:
        # Db2's bare STDDEV is the population figure; the envelope documents sample.
        return f"STDDEV_SAMP({col})"

    def _cast_to_varchar(self, expr: str) -> str:
        return f"VARCHAR({expr})"

    async def _get_columns(self, table: str, schema: str) -> list[dict[str, str]]:
        rows = await self._rows(
            "SELECT COLNAME, TYPENAME FROM SYSCAT.COLUMNS "
            "WHERE TABSCHEMA = ? AND TABNAME = ? ORDER BY COLNO",
            [fold_ident(schema), fold_ident(table)],
        )
        return [{"column_name": r["colname"], "data_type": _stats_type(r["typename"])} for r in rows]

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
            enforce_db2_read_only(
                f"SELECT 1 FROM {quote_ident(s)}.{quote_ident(t)} WHERE ({where_clause})"
            )
        return await super().analyze_column(
            table=t, column=column, where_clause=where_clause, top_n=top_n, schema=s,
        )

    def classify_result_columns(self, columns: list, rows: list):
        """Chart-axis classification: the SQL-family default."""
        return classify_result_columns_sql(columns, rows)


_RULES = {"A": "NO ACTION", "R": "RESTRICT", "C": "CASCADE", "N": "SET NULL"}


__all__ = ["Db2Connector", "fold_ident", "quote_ident"]
