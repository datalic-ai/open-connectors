"""Teradata connector — wraps ``teradatasql`` behind datalic-db-core's interfaces.

Catalog reads use the ``DBC.*V`` views (``DatabasesV``, ``TablesV``,
``ColumnsV``, ``IndicesV``, ``All_RI_ChildrenV``); statistics use
``DBC.TableSizeV`` / ``DBC.StatsV``; sessions and slow queries use
``DBC.SessionInfoV`` and the query log ``DBC.QryLogV`` (DBQL). In
Teradata a "schema" is a database (or user), so schema arguments name one.

Everything the agent or a caller writes goes through the read-only guard
(``read_guard.py``) and then runs inside a transaction that is always
rolled back.
"""

from __future__ import annotations

import asyncio
import logging
import re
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

from datalic_teradata.authoring import AUTHORING_GUIDANCE
from datalic_teradata.read_guard import (
    SQL_DIALECT,
    TeradataStatement,
    enforce_teradata_read_only,
    raise_if_not_read_only,
)
from datalic_teradata.session import open_session

logger = logging.getLogger(__name__)

#: Databases owned by Teradata itself, hidden from the navigator.
SYSTEM_DATABASES = frozenset({
    "DBC", "SYSLIB", "SYSUDTLIB", "SYSSPATIAL", "SYSBAR", "SYSJDBC", "SYSXML", "SYS_CALENDAR",
    "TD_SYSFNLIB", "TD_SYSXML", "TD_SYSGPL", "TDSTATS", "TDQCD", "TDMAPS", "TD_SERVER_DB",
    "TDWM", "TDPUSER", "SYSADMIN", "SYSTEMFE", "CRASHDUMPS", "DBCMANAGER", "LOCKLOGSHREDDER",
    "SQLJ", "EXTERNAL_AP", "PUBLIC", "ALL", "DEFAULT", "TD_ANALYTICS_DB", "VAL", "TD_SYSFNLIB",
    "TDBCMGMT", "TD_METRIC_SVC", "SAS_SYSFNLIB", "TDAAS_MAINT", "TDAAS_BAR",
})

# DBC.ColumnsV.ColumnType codes → type names.
_COLUMN_TYPES = {
    "CV": "VARCHAR", "CF": "CHAR", "CO": "CLOB", "I": "INTEGER", "I1": "BYTEINT",
    "I2": "SMALLINT", "I8": "BIGINT", "D": "DECIMAL", "F": "FLOAT", "N": "NUMBER",
    "DA": "DATE", "AT": "TIME", "TS": "TIMESTAMP", "TZ": "TIME WITH TIME ZONE",
    "SZ": "TIMESTAMP WITH TIME ZONE", "BF": "BYTE", "BV": "VARBYTE", "BO": "BLOB",
    "JN": "JSON", "XM": "XML", "PD": "PERIOD(DATE)", "PS": "PERIOD(TIMESTAMP)",
    "PT": "PERIOD(TIME)", "UT": "UDT", "A1": "ARRAY", "AN": "ARRAY",
    "YR": "INTERVAL YEAR", "MO": "INTERVAL MONTH", "DY": "INTERVAL DAY",
    "HR": "INTERVAL HOUR", "MI": "INTERVAL MINUTE", "SC": "INTERVAL SECOND",
    "YM": "INTERVAL YEAR TO MONTH", "DH": "INTERVAL DAY TO HOUR", "DS": "INTERVAL DAY TO SECOND",
}

# Teradata type names → names db-core's type normaliser and stats mixin know.
_TYPE_ALIASES = {
    "byteint": "tinyint",
    "number": "decimal",
    "byte": "binary",
    "varbyte": "varbinary",
    "xml": "text",
}

_TABLE_KINDS = ("T", "O", "Q")
_VIEW_KINDS = ("V",)
_DIRECTIONS = ("asc", "desc")
_LEADING_SELECT_RE = re.compile(r"\A(\s*SEL(?:ECT)?)((?:\s+DISTINCT|\s+ALL)?)\s+", re.IGNORECASE)


def _direction(order_dir: str | None) -> str:
    direction = (order_dir or "asc").lower()
    if direction not in _DIRECTIONS:
        raise ValueError(f"unknown sort direction: {order_dir!r} (expected 'asc' or 'desc')")
    return direction.upper()


def quote_ident(name: str) -> str:
    """Teradata delimited identifier: ``"name"``."""
    validate_identifier(name, "identifier")
    return '"' + name.replace('"', '""') + '"'


def _type_name(code: Any, length: Any, digits: Any, frac: Any) -> str:
    key = str(code or "").strip().upper()
    name = _COLUMN_TYPES.get(key, key or "UNKNOWN")
    if name in ("VARCHAR", "CHAR", "BYTE", "VARBYTE") and length:
        return f"{name}({int(length)})"
    if name == "DECIMAL" and digits is not None:
        return f"DECIMAL({int(digits)},{int(frac or 0)})"
    return name


def _stats_type(native: str) -> str:
    base = native.lower().split("(")[0].strip()
    return _TYPE_ALIASES.get(base, base)


def _strip(value: Any) -> Any:
    return value.strip() if isinstance(value, str) else value


def _fmt_bytes(n: float) -> str:
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if n < 1024:
            return f"{n:.1f} {unit}" if n != int(n) else f"{int(n)} {unit}"
        n /= 1024
    return f"{n:.1f} PB"


class TeradataConnector(BaseSQLColumnStatsMixin):
    """Teradata Vantage — read-only by construction."""

    database_type = "teradata"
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
        self._schema = config.get("database") or config.get("schema") or user

    # ------------------------------------------------------------------
    # Connection
    # ------------------------------------------------------------------

    def _pool(self) -> ThreadPoolExecutor:
        # One worker thread per connector: the connection is used from one
        # thread only, and statements on it run one at a time.
        if self._executor is None:
            self._executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix="datalic-teradata")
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
                logger.warning("[teradata] close failed: %s", e, exc_info=True)
        if self._executor is not None:
            self._executor.shutdown(wait=False)
            self._executor = None

    async def test_connection(self) -> bool:
        """Return True when a trivial query round-trips."""
        try:
            await self._query("SELECT 1")
            return True
        except Exception as e:  # noqa: BLE001 — the answer is the boolean
            logger.warning("[teradata] test_connection failed: %s", e, exc_info=True)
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
                logger.warning("[teradata] rollback after statement failed: %s", e, exc_info=True)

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
        return [{k: _strip(v) for k, v in zip(keys, r)} for r in rows]

    # ------------------------------------------------------------------
    # Introspection
    # ------------------------------------------------------------------

    async def get_version(self) -> str:
        """Server version string."""
        rows = await self._rows(
            "SELECT InfoData FROM DBC.DBCInfoV WHERE InfoKey = 'VERSION'",
        )
        return f"Teradata {rows[0]['infodata']}" if rows else "Teradata"

    async def list_databases(self) -> list[str]:
        """Databases and users that own objects (Teradata's schemas)."""
        return await self.list_schemas()

    async def list_schemas(self) -> list[str]:
        """User databases (Teradata's own databases hidden)."""
        rows = await self._rows(
            "SELECT DatabaseName FROM DBC.DatabasesV ORDER BY DatabaseName",
        )
        return [r["databasename"] for r in rows
                if str(r["databasename"]).upper() not in SYSTEM_DATABASES]

    def _schema_of(self, schema: str | None) -> str:
        s = schema or self._schema
        validate_identifier(s, "database name")
        return s

    async def _list_objects(self, schema: str | None, kinds: tuple[str, ...], label: str) -> list[dict[str, str]]:
        s = self._schema_of(schema)
        marks = ", ".join("?" for _ in kinds)
        rows = await self._rows(
            f"SELECT DatabaseName, TableName FROM DBC.TablesV WHERE DatabaseName = ? "
            f"AND TableKind IN ({marks}) ORDER BY TableName",
            [s, *kinds],
        )
        return [
            {"name": r["tablename"], "schema": r["databasename"],
             "fully_qualified": f"{quote_ident(r['databasename'])}.{quote_ident(r['tablename'])}",
             "table_type": label}
            for r in rows
        ]

    async def list_tables(self, schema: str | None = None) -> list[dict[str, str]]:
        """Tables (incl. NoPI and queue tables) in database ``schema``."""
        return await self._list_objects(schema, _TABLE_KINDS, "TABLE")

    async def list_views(self, schema: str | None = None) -> list[dict[str, str]]:
        """Views in database ``schema``."""
        return await self._list_objects(schema, _VIEW_KINDS, "VIEW")

    def _resolve(self, table: str, schema: str | None) -> tuple[str, str]:
        validate_identifier(table, "table name")
        return table, self._schema_of(schema)

    async def _indices(self, table: str, schema: str) -> list[dict[str, Any]]:
        return await self._rows(
            "SELECT IndexNumber, IndexName, IndexType, UniqueFlag, ColumnName, ColumnPosition "
            "FROM DBC.IndicesV WHERE DatabaseName = ? AND TableName = ? "
            "ORDER BY IndexNumber, ColumnPosition",
            [schema, table],
        )

    async def _foreign_keys(self, table: str, schema: str) -> list[dict[str, Any]]:
        return await self._rows(
            "SELECT IndexName, ChildKeyColumn, ParentDB, ParentTable, ParentKeyColumn "
            "FROM DBC.All_RI_ChildrenV WHERE ChildDB = ? AND ChildTable = ? ORDER BY IndexName",
            [schema, table],
        )

    async def describe_table(self, table: str, schema: str | None = None) -> SchemaResponse:
        """Columns with types, nullability, defaults, primary and foreign keys."""
        t, s = self._resolve(table, schema)
        cols = await self._rows(
            "SELECT ColumnName, ColumnType, ColumnLength, DecimalTotalDigits, "
            "DecimalFractionalDigits, Nullable, DefaultValue, CommentString "
            "FROM DBC.ColumnsV WHERE DatabaseName = ? AND TableName = ? ORDER BY ColumnId",
            [s, t],
        )
        idx = await self._indices(t, s)
        pk_cols = {i["columnname"] for i in idx if i["indextype"] == "K"}
        fk_by_col = {f["childkeycolumn"]: f"{f['parenttable']}.{f['parentkeycolumn']}"
                     for f in await self._foreign_keys(t, s)}
        kind = await self._rows(
            "SELECT TableKind FROM DBC.TablesV WHERE DatabaseName = ? AND TableName = ?", [s, t],
        )
        columns = []
        for c in cols:
            native = _type_name(c["columntype"], c["columnlength"], c["decimaltotaldigits"],
                                c["decimalfractionaldigits"])
            columns.append(ColumnInfo(
                name=c["columnname"],
                data_type=normalize_type(_TYPE_ALIASES.get(_stats_type(native), native)),
                native_type=native,
                nullable=c["nullable"] != "N",
                primary_key=c["columnname"] in pk_cols,
                foreign_key=fk_by_col.get(c["columnname"]),
                default_value=c["defaultvalue"],
                description=c["commentstring"],
            ))
        return SchemaResponse(
            name=t, database_type=self.database_type, columns=columns,
            table_type="VIEW" if kind and kind[0]["tablekind"] in _VIEW_KINDS else "TABLE",
        )

    async def get_constraints(self, table: str, schema: str | None = None) -> list[ConstraintInfo]:
        """Primary-key, unique, foreign-key and table-level check constraints."""
        t, s = self._resolve(table, schema)
        out: dict[str, ConstraintInfo] = {}
        for i in await self._indices(t, s):
            if i["indextype"] not in ("K", "U"):
                continue
            name = i["indexname"] or f"{'PK' if i['indextype'] == 'K' else 'UQ'}_{i['indexnumber']}"
            kind = CONSTRAINT_PRIMARY_KEY if i["indextype"] == "K" else CONSTRAINT_UNIQUE
            out.setdefault(name, ConstraintInfo(name=name, kind=kind, table=t)).columns.append(
                i["columnname"])
        for f in await self._foreign_keys(t, s):
            name = f["indexname"] or f"FK_{f['parenttable']}"
            c = out.setdefault(name, ConstraintInfo(
                name=name, kind=CONSTRAINT_FOREIGN_KEY, table=t,
                referenced_table=f"{f['parentdb']}.{f['parenttable']}",
            ))
            c.columns.append(f["childkeycolumn"])
            c.referenced_columns.append(f["parentkeycolumn"])
        checks = await self._rows(
            "SELECT ConstraintName, ConstraintText FROM DBC.Table_LevelConstraintsV "
            "WHERE DatabaseName = ? AND TableName = ?",
            [s, t],
        )
        for r in checks:
            out[r["constraintname"]] = ConstraintInfo(
                name=r["constraintname"], kind=CONSTRAINT_CHECK, table=t,
                check_clause=r["constrainttext"],
            )
        return list(out.values())

    async def get_indexes(self, table: str, schema: str | None = None) -> list[IndexInfo]:
        """Primary, secondary and join indexes with their columns (``DBC.IndicesV``)."""
        t, s = self._resolve(table, schema)
        labels = {"P": "primary index", "Q": "partitioned primary index", "S": "secondary",
                  "K": "primary key", "U": "unique", "J": "join index", "N": "hash index",
                  "H": "hash ordered secondary", "O": "value ordered secondary",
                  "V": "value ordered secondary"}
        out: dict[int, IndexInfo] = {}
        for i in await self._indices(t, s):
            num = int(i["indexnumber"])
            idx = out.setdefault(num, IndexInfo(
                name=i["indexname"] or f"index_{num}", table=t,
                index_type=labels.get(i["indextype"], str(i["indextype"]).lower()),
                unique=i["uniqueflag"] == "Y", primary=i["indextype"] in ("P", "Q", "K"),
            ))
            idx.columns.append(i["columnname"])
        return list(out.values())

    async def get_table_stats(self, table: str, schema: str | None = None) -> TableStats:
        """Permanent space (``DBC.TableSizeV``) and the last collected row count."""
        t, s = self._resolve(table, schema)
        size = await self._rows(
            "SELECT SUM(CurrentPerm) AS b, SUM(PeakPerm) AS peak FROM DBC.TableSizeV "
            "WHERE DatabaseName = ? AND TableName = ?",
            [s, t],
        )
        stats = await self._rows(
            "SELECT MAX(RowCount) AS rc, MAX(LastCollectTimeStamp) AS ts FROM DBC.StatsV "
            "WHERE DatabaseName = ? AND TableName = ?",
            [s, t],
        )
        b = int(size[0]["b"]) if size and size[0]["b"] is not None else None
        rc = stats[0]["rc"] if stats else None
        return TableStats(
            name=t, row_count=int(rc) if rc is not None else None,
            total_size=_fmt_bytes(b) if b is not None else None, total_size_bytes=b,
            last_modified=None,
            extra={"stats_collected": str(stats[0]["ts"]) if stats and stats[0]["ts"] else None},
        )

    async def get_database_stats(self) -> DatabaseStats:
        """Default database, version, permanent space used, table count and sessions."""
        version = await self.get_version()
        s = self._schema_of(None)
        space = await self._rows(
            "SELECT SUM(CurrentPerm) AS b FROM DBC.DiskSpaceV WHERE DatabaseName = ?", [s],
        )
        tables = await self._rows(
            "SELECT COUNT(*) AS n FROM DBC.TablesV WHERE DatabaseName = ? AND TableKind IN ('T', 'O')",
            [s],
        )
        sessions = await self._rows("SELECT COUNT(*) AS n FROM DBC.SessionInfoV")
        b = int(space[0]["b"]) if space and space[0]["b"] is not None else None
        return DatabaseStats(
            database_name=s, database_type=self.database_type, version=version,
            total_size=_fmt_bytes(b) if b is not None else None, total_size_bytes=b,
            table_count=int(tables[0]["n"]) if tables else 0,
            active_connections=int(sessions[0]["n"]) if sessions else None,
        )

    async def get_running_queries(self) -> list[RunningQuery]:
        """Logged-on sessions (``DBC.SessionInfoV``).

        The text of the statement a session is running needs the PM/API
        ``MonitorSQLText`` function and MONITOR privileges; it is not read here.
        """
        rows = await self._rows(
            "SELECT SessionNo, UserName, DefaultDataBase, LogonSource FROM DBC.SessionInfoV "
            "ORDER BY SessionNo",
        )
        return [
            RunningQuery(pid=str(r["sessionno"]), query="", state="session",
                         user=r["username"], database=r["defaultdatabase"])
            for r in rows
        ]

    async def get_slow_queries(self, limit: int = 10) -> list[SlowQuery]:
        """Slowest logged queries from DBQL (``DBC.QryLogV``; needs query logging on)."""
        n = max(1, min(int(limit), 1000))
        rows = await self._rows(
            f"SELECT TOP {n} QueryText, StartTime, FirstRespTime, NumResultRows, UserName, "
            "DefaultDatabase FROM DBC.QryLogV WHERE FirstRespTime IS NOT NULL "
            "ORDER BY (FirstRespTime - StartTime) DAY(4) TO SECOND(6) DESC",
        )
        out = []
        for r in rows:
            ms = 0.0
            if r["firstresptime"] is not None and r["starttime"] is not None:
                try:
                    ms = (r["firstresptime"] - r["starttime"]).total_seconds() * 1000.0
                except TypeError:
                    logger.warning("[teradata] unexpected DBQL time types: %r / %r",
                                   r["starttime"], r["firstresptime"])
            out.append(SlowQuery(
                query=str(r["querytext"] or "")[:500], calls=1, avg_time_ms=ms, total_time_ms=ms,
                rows_returned=r["numresultrows"], user=r["username"], database=r["defaultdatabase"],
            ))
        return out

    async def get_ddl(self, table: str, schema: str | None = None) -> str:
        """``SHOW TABLE`` / ``SHOW VIEW`` text (read-only)."""
        t, s = self._resolve(table, schema)
        kind = await self._rows(
            "SELECT TableKind FROM DBC.TablesV WHERE DatabaseName = ? AND TableName = ?", [s, t],
        )
        word = "VIEW" if kind and kind[0]["tablekind"] in _VIEW_KINDS else "TABLE"
        _, rows = await self._query(f"SHOW {word} {quote_ident(s)}.{quote_ident(t)}")
        return "\n".join(str(r[0]) for r in rows).replace("\r", "\n")

    async def explain(self, query: str | dict | list, analyze: bool = False) -> ExplainResult:
        """Teradata ``EXPLAIN`` text — the query is planned, not executed."""
        if analyze:
            raise ValueError("Teradata EXPLAIN does not execute; analyze=True is not supported")
        if not isinstance(query, str):
            raise ValueError("Teradata requires a SQL query string")
        checked = enforce_teradata_read_only(query)
        _, rows = await self._query(f"EXPLAIN {checked.prefix}{checked.body}")
        return ExplainResult(plan_text="\n".join(str(r[0]) for r in rows))

    async def introspect_scope(self) -> dict:
        """Databases visible to the user (Teradata's schemas), for the scope picker."""
        databases: list[dict[str, Any]] = []
        try:
            for name in await self.list_schemas():
                databases.append({"name": name, "schema_count": 1, "table_count": 0})
        except Exception as e:  # noqa: BLE001 — scope discovery must not break connect
            logger.warning("[teradata] introspect_scope failed: %s", e, exc_info=True)
        return {"databases": databases, "objects": []}

    # ------------------------------------------------------------------
    # Query execution
    # ------------------------------------------------------------------

    def enforce_read_only(self, query: str) -> None:
        """Raise ``ReadOnlyViolationError`` unless ``query`` is one Teradata read."""
        raise_if_not_read_only(query)

    @staticmethod
    def _paged_sql(
        checked: TeradataStatement, max_rows: int | None, order_by: str | None,
        direction: str, offset: int,
    ) -> str:
        prefix, body, root = checked.prefix, checked.body, checked.statement.root
        if order_by or offset:
            # A Teradata derived table may not carry ORDER BY: drop the inner
            # one (the page order is set outside) by regenerating the
            # statement from its tree without it.
            if isinstance(root, exp.Select) and root.args.get("order"):
                inner = root.copy()
                inner.set("order", None)
                body = inner.sql(dialect=SQL_DIALECT)
            if order_by:
                window = f"ROW_NUMBER() OVER (ORDER BY {quote_ident(order_by)} {direction})"
                outer_order = f" ORDER BY {quote_ident(order_by)} {direction}"
            else:
                window = "SUM(1) OVER (ROWS UNBOUNDED PRECEDING)"
                outer_order = ""
            first = int(offset) + 1
            qualify = f" QUALIFY {window} >= {first}"
            if max_rows:
                qualify = f" QUALIFY {window} BETWEEN {first} AND {int(offset) + int(max_rows) + 1}"
            return f"{prefix}SELECT * FROM (\n{body}\n) AS dq{qualify}{outer_order}"
        if (
            max_rows and not checked.has_row_limit and isinstance(root, exp.Select)
            and not root.args.get("qualify") and not root.args.get("limit")
            and root.find(exp.TableSample) is None  # TOP and SAMPLE cannot be combined
            and _LEADING_SELECT_RE.match(body)
        ):
            # Teradata caps rows with SELECT [DISTINCT] TOP n.
            capped = _LEADING_SELECT_RE.sub(
                lambda m: f"{m.group(1)}{m.group(2)} TOP {int(max_rows) + 1} ", body, count=1,
            )
            return f"{prefix}{capped}"
        return f"{prefix}{body}"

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
        """Run one read-only statement; page / sort / cap it in Teradata's spelling."""
        if not isinstance(query, str):
            raise ValueError("Teradata requires a SQL query string")
        checked = enforce_teradata_read_only(query)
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
        """``limit`` rows of ``table`` in the default database (``TOP n``)."""
        t, s = self._resolve(table, None)
        return await self.execute(
            f"SELECT TOP {int(limit)} * FROM {quote_ident(s)}.{quote_ident(t)}", max_rows=limit,
        )

    async def read_rows(
        self, table: str, limit: int, offset: int = 0,
        order_by: str | None = None, order_dir: str = "asc",
    ) -> QueryResponse:
        """Deterministic page of ``table`` (``QUALIFY ROW_NUMBER() ... BETWEEN``)."""
        t, s = self._resolve(table, None)
        if order_by:
            order = f"{quote_ident(order_by)} {_direction(order_dir)}"
        else:
            # A stable order is needed to page; the first column is always there.
            cols = await self._rows(
                "SELECT ColumnName FROM DBC.ColumnsV WHERE DatabaseName = ? AND TableName = ? "
                "ORDER BY ColumnId",
                [s, t],
            )
            order = quote_ident(cols[0]["columnname"]) if cols else "1"
        first = int(offset) + 1
        return await self.execute(
            f"SELECT * FROM {quote_ident(s)}.{quote_ident(t)} "
            f"QUALIFY ROW_NUMBER() OVER (ORDER BY {order}) BETWEEN {first} AND {first + int(limit) - 1} "
            f"ORDER BY {order}",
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
            raise ValueError("Teradata requires a SQL query string")
        checked = enforce_teradata_read_only(query)
        body, root = checked.body, checked.statement.root
        if isinstance(root, exp.Select) and root.args.get("order") and not root.args.get("limit"):
            inner = root.copy()
            inner.set("order", None)  # ORDER BY is not allowed in a derived table
            body = inner.sql(dialect=SQL_DIALECT)
        rows = await self._rows(f"{checked.prefix}SELECT COUNT(*) AS n FROM (\n{body}\n) AS dq")
        return int(rows[0]["n"]) if rows else 0

    # ------------------------------------------------------------------
    # Column profiling (BaseSQLColumnStatsMixin hooks)
    # ------------------------------------------------------------------

    def _get_schema(self) -> str:
        return self._schema

    def _quote(self, identifier: str) -> str:
        return quote_ident(identifier)

    def _limit_clause(self, n: int) -> str:
        # Teradata has no trailing LIMIT; the top-N query is built with TOP below.
        return ""

    def _build_top_values_query(self, qc: str, qt: str, limit: int = 20) -> str:
        return (
            f"SELECT TOP {int(limit)} {self._cast_to_varchar(qc)} AS val, COUNT(*) AS cnt "
            f"FROM {qt} WHERE {qc} IS NOT NULL GROUP BY 1 ORDER BY 2 DESC"
        )

    def _avg_expression(self, col: str) -> str:
        return f"AVG(CAST({col} AS FLOAT))"

    def _stddev_expression(self, col: str) -> str:
        return f"STDDEV_SAMP({col})"

    def _cast_to_varchar(self, expr: str) -> str:
        return f"CAST({expr} AS VARCHAR(256))"

    async def _get_columns(self, table: str, schema: str) -> list[dict[str, str]]:
        rows = await self._rows(
            "SELECT ColumnName, ColumnType FROM DBC.ColumnsV WHERE DatabaseName = ? "
            "AND TableName = ? ORDER BY ColumnId",
            [schema, table],
        )
        return [{"column_name": r["columnname"],
                 "data_type": _stats_type(_type_name(r["columntype"], None, None, None))}
                for r in rows]

    async def _execute_stats_query(
        self, query: str, params: list | None = None,
    ) -> list[dict[str, Any]]:
        # VALUE is a reserved word in Teradata; the shared top-N composer
        # uses it as a bare alias, so quote it here.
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
            enforce_teradata_read_only(
                f"SELECT 1 FROM {quote_ident(s)}.{quote_ident(t)} WHERE ({where_clause})"
            )
        envelope = await super().analyze_column(
            table=t, column=column, where_clause=where_clause, top_n=top_n, schema=s,
        )
        if envelope.get("top_values"):
            envelope["top_values"] = envelope["top_values"][:top_n]
        return envelope

    def classify_result_columns(self, columns: list, rows: list):
        """Chart-axis classification: the SQL-family default."""
        return classify_result_columns_sql(columns, rows)


__all__ = ["TeradataConnector", "quote_ident"]
