"""Firebird connector — wraps ``firebird-driver`` behind datalic-db-core's interfaces.

Catalog reads use the ``RDB$`` system tables; monitoring uses the ``MON$``
tables. Firebird (through 5.x) has no schema level: every object lives in
the one database, so schema arguments are accepted and ignored.

Everything the agent or a caller writes goes through the read-only guard
(``read_guard.py``) and then runs in a server-enforced read-only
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
    ExplainResult,
    IndexInfo,
    QueryResponse,
    RunningQuery,
    SchemaResponse,
    TableStats,
    classify_result_columns_sql,
    normalize_type,
)
from datalic_db_core.security import validate_identifier

from datalic_firebird.authoring import AUTHORING_GUIDANCE
from datalic_firebird.read_guard import (
    FirebirdStatement,
    enforce_firebird_read_only,
    raise_if_not_read_only,
)
from datalic_firebird.session import open_session

logger = logging.getLogger(__name__)

# RDB$FIELDS.RDB$FIELD_TYPE codes.
_FIELD_TYPES = {
    7: "SMALLINT", 8: "INTEGER", 10: "FLOAT", 12: "DATE", 13: "TIME", 14: "CHAR",
    16: "BIGINT", 23: "BOOLEAN", 24: "DECFLOAT(16)", 25: "DECFLOAT(34)", 26: "INT128",
    27: "DOUBLE PRECISION", 28: "TIME WITH TIME ZONE", 29: "TIMESTAMP WITH TIME ZONE",
    35: "TIMESTAMP", 37: "VARCHAR", 261: "BLOB",
}
_EXACT_NUMERIC = {7, 8, 16, 26}

# Firebird type names → names db-core's type normaliser and stats mixin know.
_TYPE_ALIASES = {
    "int128": "bigint",
    "decfloat(16)": "decimal",
    "decfloat(34)": "decimal",
    "blob sub_type text": "text",
    "time with time zone": "time",
    "timestamp with time zone": "timestamp with time zone",
}

_DIRECTIONS = ("asc", "desc")
# Stands in for the schema the shared column-stats composer insists on.
_NO_SCHEMA = "__datalic_no_schema__"
# Aliases the shared column-stats composer uses that Firebird reserves.
_RESERVED_ALIASES = ("row_count", "value")


def _direction(order_dir: str | None) -> str:
    direction = (order_dir or "asc").lower()
    if direction not in _DIRECTIONS:
        raise ValueError(f"unknown sort direction: {order_dir!r} (expected 'asc' or 'desc')")
    return direction.upper()


def quote_ident(name: str) -> str:
    """Firebird (dialect 3) delimited identifier: ``"name"``."""
    validate_identifier(name, "identifier")
    return '"' + name.replace('"', '""') + '"'


def fold_ident(name: str) -> str:
    """Catalog spelling: Firebird stores unquoted identifiers in upper case."""
    if name and name == name.lower() and name.replace("_", "").replace("$", "").isalnum():
        return name.upper()
    return name


def _type_name(ftype: Any, subtype: Any, length: Any, precision: Any, scale: Any,
               char_length: Any) -> str:
    code = int(ftype) if ftype is not None else -1
    sub = int(subtype or 0)
    if code in _EXACT_NUMERIC and sub in (1, 2):
        kind = "NUMERIC" if sub == 1 else "DECIMAL"
        return f"{kind}({int(precision or 0)},{-int(scale or 0)})"
    if code in _EXACT_NUMERIC and scale and int(scale) < 0:
        return f"NUMERIC({int(precision or 18)},{-int(scale)})"
    if code in (14, 37):
        size = char_length if char_length is not None else length
        return f"{_FIELD_TYPES[code]}({int(size or 0)})"
    if code == 261:
        return "BLOB SUB_TYPE TEXT" if sub == 1 else "BLOB"
    return _FIELD_TYPES.get(code, f"TYPE{code}")


def _stats_type(native: str) -> str:
    low = native.lower()
    base = _TYPE_ALIASES.get(low) or low.split("(")[0]
    return _TYPE_ALIASES.get(base, base)


def _strip(value: Any) -> Any:
    return value.strip() if isinstance(value, str) else value


def _fmt_bytes(n: float) -> str:
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if n < 1024:
            return f"{n:.1f} {unit}" if n != int(n) else f"{int(n)} {unit}"
        n /= 1024
    return f"{n:.1f} PB"


class FirebirdConnector(BaseSQLColumnStatsMixin):
    """Firebird 3+ — read-only by construction."""

    database_type = "firebird"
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
        # No schema level: the mixin's qualified name is just the table.
        self._schema = ""

    # ------------------------------------------------------------------
    # Connection
    # ------------------------------------------------------------------

    def _pool(self) -> ThreadPoolExecutor:
        # One worker thread per connector: the connection is used from one
        # thread only, and statements on it run one at a time.
        if self._executor is None:
            self._executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix="datalic-firebird")
        return self._executor

    async def connect(self) -> None:
        """Open the connection (read-only transactions) if it is not open yet."""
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
                logger.warning("[firebird] close failed: %s", e, exc_info=True)
        if self._executor is not None:
            self._executor.shutdown(wait=False)
            self._executor = None

    async def test_connection(self) -> bool:
        """Return True when a trivial query round-trips."""
        try:
            await self._query("SELECT 1 FROM RDB$DATABASE")
            return True
        except Exception as e:  # noqa: BLE001 — the answer is the boolean
            logger.warning("[firebird] test_connection failed: %s", e, exc_info=True)
            return False

    def _run_sync(self, fn: Callable[[], Any]) -> Any:
        try:
            return fn()
        finally:
            # Every statement ends its (read-only) transaction.
            try:
                self._session.rollback()
            except Exception as e:  # noqa: BLE001
                logger.warning("[firebird] rollback after statement failed: %s", e, exc_info=True)

    async def _call(self, fn: Callable[[], Any]) -> Any:
        await self.connect()
        loop = asyncio.get_running_loop()
        async with self._lock:
            return await loop.run_in_executor(self._pool(), self._run_sync, fn)

    async def _query(
        self, sql: str, params: list[Any] | None = None, *,
        max_rows: int | None = None, timeout_seconds: int | None = None,
    ) -> tuple[list[str], list[tuple]]:
        await self.connect()
        session = self._session
        return await self._call(lambda: session.query(sql, params, max_rows, timeout_seconds))

    async def _rows(self, sql: str, params: list[Any] | None = None) -> list[dict[str, Any]]:
        cols, rows = await self._query(sql, params)
        keys = [c.lower() for c in cols]
        return [{k: _strip(v) for k, v in zip(keys, r)} for r in rows]

    # ------------------------------------------------------------------
    # Introspection
    # ------------------------------------------------------------------

    async def get_version(self) -> str:
        """Server engine version."""
        rows = await self._rows(
            "SELECT RDB$GET_CONTEXT('SYSTEM', 'ENGINE_VERSION') AS v FROM RDB$DATABASE",
        )
        return f"Firebird {rows[0]['v']}" if rows else "Firebird"

    async def list_databases(self) -> list[str]:
        """The database this connection is attached to."""
        return [str(self.config.get("database", ""))]

    async def list_schemas(self) -> list[str]:
        """Firebird has no schema level; always empty."""
        return []

    async def _list_relations(self, views: bool) -> list[dict[str, str]]:
        rows = await self._rows(
            "SELECT RDB$RELATION_NAME AS name FROM RDB$RELATIONS "
            "WHERE COALESCE(RDB$SYSTEM_FLAG, 0) = 0 AND RDB$VIEW_BLR IS "
            + ("NOT NULL" if views else "NULL")
            + " ORDER BY RDB$RELATION_NAME",
        )
        return [
            {"name": r["name"], "schema": "", "fully_qualified": quote_ident(r["name"]),
             "table_type": "VIEW" if views else "TABLE"}
            for r in rows
        ]

    async def list_tables(self, schema: str | None = None) -> list[dict[str, str]]:
        """User tables (``schema`` is ignored — Firebird has none)."""
        return await self._list_relations(views=False)

    async def list_views(self, schema: str | None = None) -> list[dict[str, str]]:
        """User views."""
        return await self._list_relations(views=True)

    @staticmethod
    def _resolve(table: str) -> str:
        validate_identifier(table, "table name")
        return fold_ident(table)

    async def _keyed_constraints(self, table: str) -> list[dict[str, Any]]:
        return await self._rows(
            "SELECT rc.RDB$CONSTRAINT_NAME AS cname, rc.RDB$CONSTRAINT_TYPE AS ctype, "
            "s.RDB$FIELD_NAME AS col, rc.RDB$INDEX_NAME AS idx "
            "FROM RDB$RELATION_CONSTRAINTS rc "
            "JOIN RDB$INDEX_SEGMENTS s ON s.RDB$INDEX_NAME = rc.RDB$INDEX_NAME "
            "WHERE rc.RDB$RELATION_NAME = ? "
            "AND rc.RDB$CONSTRAINT_TYPE IN ('PRIMARY KEY', 'UNIQUE', 'FOREIGN KEY') "
            "ORDER BY rc.RDB$CONSTRAINT_NAME, s.RDB$FIELD_POSITION",
            [table],
        )

    async def _foreign_keys(self, table: str) -> list[dict[str, Any]]:
        return await self._rows(
            "SELECT rc.RDB$CONSTRAINT_NAME AS cname, s.RDB$FIELD_NAME AS col, "
            "pk.RDB$RELATION_NAME AS ref_table, ps.RDB$FIELD_NAME AS ref_col, "
            "ref.RDB$UPDATE_RULE AS upd, ref.RDB$DELETE_RULE AS del "
            "FROM RDB$RELATION_CONSTRAINTS rc "
            "JOIN RDB$REF_CONSTRAINTS ref ON ref.RDB$CONSTRAINT_NAME = rc.RDB$CONSTRAINT_NAME "
            "JOIN RDB$RELATION_CONSTRAINTS pk ON pk.RDB$CONSTRAINT_NAME = ref.RDB$CONST_NAME_UQ "
            "JOIN RDB$INDEX_SEGMENTS s ON s.RDB$INDEX_NAME = rc.RDB$INDEX_NAME "
            "JOIN RDB$INDEX_SEGMENTS ps ON ps.RDB$INDEX_NAME = pk.RDB$INDEX_NAME "
            "AND ps.RDB$FIELD_POSITION = s.RDB$FIELD_POSITION "
            "WHERE rc.RDB$RELATION_NAME = ? AND rc.RDB$CONSTRAINT_TYPE = 'FOREIGN KEY' "
            "ORDER BY rc.RDB$CONSTRAINT_NAME, s.RDB$FIELD_POSITION",
            [table],
        )

    async def _columns(self, table: str) -> list[dict[str, Any]]:
        return await self._rows(
            "SELECT rf.RDB$FIELD_NAME AS name, f.RDB$FIELD_TYPE AS ftype, "
            "f.RDB$FIELD_SUB_TYPE AS subtype, f.RDB$FIELD_LENGTH AS flen, "
            "f.RDB$FIELD_PRECISION AS fprec, f.RDB$FIELD_SCALE AS fscale, "
            "f.RDB$CHARACTER_LENGTH AS clen, "
            "COALESCE(rf.RDB$NULL_FLAG, f.RDB$NULL_FLAG, 0) AS notnull, "
            "COALESCE(rf.RDB$DEFAULT_SOURCE, f.RDB$DEFAULT_SOURCE) AS dflt, "
            "rf.RDB$DESCRIPTION AS descr "
            "FROM RDB$RELATION_FIELDS rf JOIN RDB$FIELDS f ON f.RDB$FIELD_NAME = rf.RDB$FIELD_SOURCE "
            "WHERE rf.RDB$RELATION_NAME = ? ORDER BY rf.RDB$FIELD_POSITION",
            [table],
        )

    async def describe_table(self, table: str, schema: str | None = None) -> SchemaResponse:
        """Columns with types, nullability, defaults, primary and foreign keys."""
        t = self._resolve(table)
        cols = await self._columns(t)
        keys = await self._keyed_constraints(t)
        pk_cols = {k["col"] for k in keys if k["ctype"] == "PRIMARY KEY"}
        fk_by_col = {fk["col"]: f"{fk['ref_table']}.{fk['ref_col']}" for fk in await self._foreign_keys(t)}
        kind = await self._rows(
            "SELECT RDB$VIEW_BLR IS NOT NULL AS is_view FROM RDB$RELATIONS WHERE RDB$RELATION_NAME = ?",
            [t],
        )
        columns = []
        for c in cols:
            native = _type_name(c["ftype"], c["subtype"], c["flen"], c["fprec"], c["fscale"], c["clen"])
            dflt = c["dflt"]
            if isinstance(dflt, str) and dflt.upper().startswith("DEFAULT "):
                dflt = dflt[8:]
            columns.append(ColumnInfo(
                name=c["name"],
                data_type=normalize_type(_stats_type(native)),
                native_type=native,
                nullable=not int(c["notnull"] or 0),
                primary_key=c["name"] in pk_cols,
                foreign_key=fk_by_col.get(c["name"]),
                default_value=dflt,
                description=c["descr"] if isinstance(c["descr"], str) else None,
            ))
        return SchemaResponse(
            name=t, database_type=self.database_type, columns=columns,
            table_type="VIEW" if kind and kind[0]["is_view"] else "TABLE",
        )

    async def get_constraints(self, table: str, schema: str | None = None) -> list[ConstraintInfo]:
        """Primary-key, unique, foreign-key and check constraints."""
        t = self._resolve(table)
        out: dict[str, ConstraintInfo] = {}
        for k in await self._keyed_constraints(t):
            if k["ctype"] == "FOREIGN KEY":
                continue
            kind = CONSTRAINT_PRIMARY_KEY if k["ctype"] == "PRIMARY KEY" else CONSTRAINT_UNIQUE
            out.setdefault(k["cname"], ConstraintInfo(name=k["cname"], kind=kind, table=t)) \
                .columns.append(k["col"])
        for fk in await self._foreign_keys(t):
            c = out.setdefault(fk["cname"], ConstraintInfo(
                name=fk["cname"], kind=CONSTRAINT_FOREIGN_KEY, table=t,
                referenced_table=fk["ref_table"], on_update=fk["upd"], on_delete=fk["del"],
            ))
            c.columns.append(fk["col"])
            c.referenced_columns.append(fk["ref_col"])
        checks = await self._rows(
            "SELECT DISTINCT rc.RDB$CONSTRAINT_NAME AS cname, tr.RDB$TRIGGER_SOURCE AS src "
            "FROM RDB$RELATION_CONSTRAINTS rc "
            "JOIN RDB$CHECK_CONSTRAINTS cc ON cc.RDB$CONSTRAINT_NAME = rc.RDB$CONSTRAINT_NAME "
            "JOIN RDB$TRIGGERS tr ON tr.RDB$TRIGGER_NAME = cc.RDB$TRIGGER_NAME "
            "WHERE rc.RDB$RELATION_NAME = ? AND rc.RDB$CONSTRAINT_TYPE = 'CHECK'",
            [t],
        )
        for r in checks:
            src = str(r["src"] or "")
            if src.upper().startswith("CHECK"):
                src = src[5:].strip()
            out[r["cname"]] = ConstraintInfo(name=r["cname"], kind=CONSTRAINT_CHECK, table=t,
                                             check_clause=src)
        return list(out.values())

    async def get_indexes(self, table: str, schema: str | None = None) -> list[IndexInfo]:
        """Indexes with their columns (``RDB$INDICES`` / ``RDB$INDEX_SEGMENTS``)."""
        t = self._resolve(table)
        rows = await self._rows(
            "SELECT i.RDB$INDEX_NAME AS name, i.RDB$UNIQUE_FLAG AS uniq, i.RDB$INDEX_TYPE AS itype, "
            "s.RDB$FIELD_NAME AS col, rc.RDB$CONSTRAINT_TYPE AS ctype "
            "FROM RDB$INDICES i "
            "LEFT JOIN RDB$INDEX_SEGMENTS s ON s.RDB$INDEX_NAME = i.RDB$INDEX_NAME "
            "LEFT JOIN RDB$RELATION_CONSTRAINTS rc ON rc.RDB$INDEX_NAME = i.RDB$INDEX_NAME "
            "WHERE i.RDB$RELATION_NAME = ? ORDER BY i.RDB$INDEX_NAME, s.RDB$FIELD_POSITION",
            [t],
        )
        out: dict[str, IndexInfo] = {}
        for r in rows:
            idx = out.setdefault(r["name"], IndexInfo(
                name=r["name"], table=t,
                index_type="btree desc" if int(r["itype"] or 0) == 1 else "btree",
                unique=int(r["uniq"] or 0) == 1, primary=r["ctype"] == "PRIMARY KEY",
            ))
            if r["col"]:
                idx.columns.append(r["col"])
        return list(out.values())

    async def get_table_stats(self, table: str, schema: str | None = None) -> TableStats:
        """Exact row count plus index selectivity (Firebird keeps no table statistics)."""
        t = self._resolve(table)
        count = await self.count_rows(t)
        idx = await self._rows(
            "SELECT RDB$INDEX_NAME AS name, RDB$STATISTICS AS sel FROM RDB$INDICES "
            "WHERE RDB$RELATION_NAME = ?",
            [t],
        )
        return TableStats(name=t, row_count=count,
                          extra={"index_selectivity": {r["name"]: r["sel"] for r in idx}})

    async def get_database_stats(self) -> DatabaseStats:
        """Database size (pages × page size), table count and attachments."""
        version = await self.get_version()
        db = await self._rows("SELECT MON$PAGE_SIZE AS ps, MON$PAGES AS pages FROM MON$DATABASE")
        tables = await self._rows(
            "SELECT COUNT(*) AS n FROM RDB$RELATIONS "
            "WHERE COALESCE(RDB$SYSTEM_FLAG, 0) = 0 AND RDB$VIEW_BLR IS NULL",
        )
        att = await self._rows("SELECT COUNT(*) AS n FROM MON$ATTACHMENTS")
        size = int(db[0]["ps"]) * int(db[0]["pages"]) if db else None
        return DatabaseStats(
            database_name=str(self.config.get("database", "")), database_type=self.database_type,
            version=version, total_size=_fmt_bytes(size) if size is not None else None,
            total_size_bytes=size, table_count=int(tables[0]["n"]) if tables else 0,
            active_connections=int(att[0]["n"]) if att else None,
        )

    async def get_running_queries(self) -> list[RunningQuery]:
        """Active statements (``MON$STATEMENTS`` joined to ``MON$ATTACHMENTS``)."""
        rows = await self._rows(
            "SELECT s.MON$ATTACHMENT_ID AS pid, s.MON$SQL_TEXT AS sql_text, "
            "DATEDIFF(MILLISECOND FROM s.MON$TIMESTAMP TO CURRENT_TIMESTAMP) AS ms, "
            "a.MON$USER AS usr, a.MON$REMOTE_ADDRESS AS addr "
            "FROM MON$STATEMENTS s JOIN MON$ATTACHMENTS a ON a.MON$ATTACHMENT_ID = s.MON$ATTACHMENT_ID "
            "WHERE s.MON$STATE = 1 AND s.MON$ATTACHMENT_ID <> CURRENT_CONNECTION "
            "ORDER BY s.MON$TIMESTAMP",
        )
        return [
            RunningQuery(pid=str(r["pid"]), query=str(r["sql_text"] or "")[:500], state="active",
                         duration_ms=float(r["ms"] or 0), user=r["usr"],
                         database=str(self.config.get("database", "")))
            for r in rows
        ]

    async def explain(self, query: str | dict | list, analyze: bool = False) -> ExplainResult:
        """Optimizer plan from preparing the statement — it is never executed."""
        if analyze:
            raise ValueError("Firebird plans come from prepare; analyze=True is not supported")
        if not isinstance(query, str):
            raise ValueError("Firebird requires a SQL query string")
        checked = enforce_firebird_read_only(query)
        await self.connect()
        session = self._session
        text = await self._call(lambda: session.plan(checked.body))
        return ExplainResult(plan_text=text)

    async def introspect_scope(self) -> dict:
        """The attached database (Firebird has no schema level)."""
        databases: list[dict[str, Any]] = []
        try:
            tables = await self.list_tables()
            databases.append({"name": str(self.config.get("database", "")), "schema_count": 0,
                              "table_count": len(tables)})
        except Exception as e:  # noqa: BLE001 — scope discovery must not break connect
            logger.warning("[firebird] introspect_scope failed: %s", e, exc_info=True)
        return {"databases": databases, "objects": []}

    # ------------------------------------------------------------------
    # Query execution
    # ------------------------------------------------------------------

    def enforce_read_only(self, query: str) -> None:
        """Raise ``ReadOnlyViolationError`` unless ``query`` is one Firebird read."""
        raise_if_not_read_only(query)

    @staticmethod
    def _paged_sql(
        checked: FirebirdStatement, max_rows: int | None, order_by: str | None,
        direction: str, offset: int,
    ) -> str:
        body = checked.body
        if order_by or offset:
            clauses = f" ORDER BY {quote_ident(order_by)} {direction}" if order_by else ""
            clauses += f" OFFSET {int(offset)} ROWS"
            if max_rows:
                clauses += f" FETCH NEXT {int(max_rows) + 1} ROWS ONLY"
            return f"SELECT * FROM (\n{body}\n) dq{clauses}"
        if (
            max_rows and not checked.has_row_limit
            and isinstance(checked.statement.root, (exp.Select, exp.SetOperation))
        ):
            # Firebird 3+ takes a trailing FETCH FIRST; the newline ends any
            # trailing line comment first.
            return f"{body}\nFETCH FIRST {int(max_rows) + 1} ROWS ONLY"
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
        """Run one read-only statement; page / sort / cap it in Firebird's spelling."""
        if not isinstance(query, str):
            raise ValueError("Firebird requires a SQL query string")
        checked = enforce_firebird_read_only(query)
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
        """First ``limit`` rows of ``table``."""
        t = self._resolve(table)
        return await self.execute(
            f"SELECT * FROM {quote_ident(t)} FETCH FIRST {int(limit)} ROWS ONLY", max_rows=limit,
        )

    async def read_rows(
        self, table: str, limit: int, offset: int = 0,
        order_by: str | None = None, order_dir: str = "asc",
    ) -> QueryResponse:
        """Deterministic page of ``table`` (``OFFSET … FETCH NEXT``)."""
        t = self._resolve(table)
        clause = f" ORDER BY {quote_ident(order_by)} {_direction(order_dir)}" if order_by else ""
        return await self.execute(
            f"SELECT * FROM {quote_ident(t)}{clause} "
            f"OFFSET {int(offset)} ROWS FETCH NEXT {int(limit)} ROWS ONLY",
            max_rows=limit,
        )

    async def count_rows(self, table: str, schema: str | None = None) -> int:
        """Exact ``COUNT(*)`` of ``table``."""
        t = self._resolve(table)
        rows = await self._rows(f"SELECT COUNT(*) AS n FROM {quote_ident(t)}")
        return int(rows[0]["n"]) if rows else 0

    async def count_query(self, query: str | dict | list) -> int:
        """Exact row count of an arbitrary read query's result."""
        if not isinstance(query, str):
            raise ValueError("Firebird requires a SQL query string")
        checked = enforce_firebird_read_only(query)
        rows = await self._rows(f"SELECT COUNT(*) AS n FROM (\n{checked.body}\n) dq")
        return int(rows[0]["n"]) if rows else 0

    # ------------------------------------------------------------------
    # Column profiling (BaseSQLColumnStatsMixin hooks)
    # ------------------------------------------------------------------

    def _get_schema(self) -> str:
        return ""

    def _quote(self, identifier: str) -> str:
        return quote_ident(identifier)

    def _limit_clause(self, n: int) -> str:
        return f"FETCH FIRST {int(n)} ROWS ONLY"

    def _stddev_expression(self, col: str) -> str:
        return f"STDDEV_SAMP({col})"

    def _cast_to_varchar(self, expr: str) -> str:
        return f"CAST({expr} AS VARCHAR(256))"

    async def _get_columns(self, table: str, schema: str) -> list[dict[str, str]]:
        rows = await self._columns(fold_ident(table))
        return [
            {"column_name": r["name"],
             "data_type": _stats_type(_type_name(r["ftype"], r["subtype"], r["flen"],
                                                 r["fprec"], r["fscale"], r["clen"]))}
            for r in rows
        ]

    async def _execute_stats_query(
        self, query: str, params: list | None = None,
    ) -> list[dict[str, Any]]:
        # The shared composer qualifies the table as "<schema>"."<table>";
        # Firebird has no schema, so drop the placeholder qualifier. ROW_COUNT
        # and VALUE are reserved words in Firebird, so the composer's bare
        # aliases are quoted (found by the live suite: "Token unknown - row_count").
        query = query.replace(f"{quote_ident(_NO_SCHEMA)}.", "")
        for alias in _RESERVED_ALIASES:
            query = query.replace(f" AS {alias}", f' AS "{alias}"')
        return await self._rows(query, params)

    async def get_column_stats(self, table: str, schema: str | None = None) -> dict:
        """Per-column statistics (the shared SQL-family algorithm)."""
        return await super().get_column_stats(self._resolve(table), _NO_SCHEMA)

    async def analyze_column(
        self,
        table: str,
        column: str,
        where_clause: str | None = None,
        top_n: int = 10,
        schema: str | None = None,
    ) -> dict[str, Any]:
        """Single-column profile; ``schema`` is ignored, ``where_clause`` is guarded first."""
        t = self._resolve(table)
        if where_clause:
            enforce_firebird_read_only(f"SELECT 1 FROM {quote_ident(t)} WHERE ({where_clause})")
        # The mixin requires a schema; the placeholder's quoted form is
        # stripped again in _execute_stats_query.
        return await super().analyze_column(
            table=t, column=column, where_clause=where_clause, top_n=top_n, schema=_NO_SCHEMA,
        )

    def classify_result_columns(self, columns: list, rows: list):
        """Chart-axis classification: the SQL-family default."""
        return classify_result_columns_sql(columns, rows)


__all__ = ["FirebirdConnector", "fold_ident", "quote_ident"]
