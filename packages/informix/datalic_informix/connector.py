"""IBM Informix connector — ``ibm_db`` over DRDA behind datalic-db-core's interfaces.

Catalog reads use the database's system catalog (``systables``,
``syscolumns``, ``sysconstraints``, ``sysindexes``, ``sysreferences``);
monitoring uses the ``sysmaster`` database. In Informix a "schema" is the
table owner, so schema arguments filter on ``systables.owner``.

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

from datalic_informix.authoring import AUTHORING_GUIDANCE
from datalic_informix.read_guard import (
    InformixStatement,
    enforce_informix_read_only,
    raise_if_not_read_only,
)
from datalic_informix.session import open_session

logger = logging.getLogger(__name__)

#: First tabid of a user object; lower tabids are the system catalog.
FIRST_USER_TABID = 100

# syscolumns.coltype base codes (the NOT NULL flag adds 256).
_COLTYPES = {
    0: "CHAR", 1: "SMALLINT", 2: "INTEGER", 3: "FLOAT", 4: "SMALLFLOAT",
    5: "DECIMAL", 6: "SERIAL", 7: "DATE", 8: "MONEY", 9: "NULL", 10: "DATETIME",
    11: "BYTE", 12: "TEXT", 13: "VARCHAR", 14: "INTERVAL", 15: "NCHAR",
    16: "NVARCHAR", 17: "INT8", 18: "SERIAL8", 19: "SET", 20: "MULTISET",
    21: "LIST", 22: "ROW", 23: "COLLECTION", 40: "LVARCHAR", 41: "BLOB",
    43: "LVARCHAR", 45: "BOOLEAN", 52: "BIGINT", 53: "BIGSERIAL",
}
_NOT_NULL_FLAG = 256

# Informix type names → names db-core's type normaliser and stats mixin know.
_TYPE_ALIASES = {
    "smallfloat": "real",
    "serial": "integer",
    "serial8": "bigint",
    "bigserial": "bigint",
    "int8": "bigint",
    "money": "decimal",
    "lvarchar": "varchar",
    "nchar": "char",
    "nvarchar": "varchar",
    "byte": "binary",
    "datetime": "timestamp",
}

_TABTYPES = {"T": "TABLE", "V": "VIEW", "S": "SYNONYM", "P": "SYNONYM", "E": "EXTERNAL TABLE"}
_DIRECTIONS = ("asc", "desc")
_PLAIN_IDENT_RE = re.compile(r"\A[A-Za-z_][A-Za-z0-9_$]*\Z")
_LEADING_SELECT_RE = re.compile(r"\A\s*SELECT\b", re.IGNORECASE)


def _direction(order_dir: str | None) -> str:
    direction = (order_dir or "asc").lower()
    if direction not in _DIRECTIONS:
        raise ValueError(f"unknown sort direction: {order_dir!r} (expected 'asc' or 'desc')")
    return direction.upper()


def quote_ident(name: str) -> str:
    """Informix identifier.

    A plain name is left unquoted (Informix folds it to lower case, which
    is how the catalog stores it). Anything else is double-quoted — which
    Informix reads as an identifier only when the client sets DELIMIDENT;
    the DRDA path does.
    """
    validate_identifier(name, "identifier")
    if _PLAIN_IDENT_RE.match(name):
        return name
    return '"' + name.replace('"', '""') + '"'


def fold_ident(name: str) -> str:
    """Catalog spelling of a plain name: Informix stores unquoted names lower case."""
    if name and _PLAIN_IDENT_RE.match(name):
        return name.lower()
    return name


def _coltype_name(coltype: int) -> str:
    return _COLTYPES.get(int(coltype) % _NOT_NULL_FLAG, f"TYPE{int(coltype) % _NOT_NULL_FLAG}")


def _native_type(coltype: int, collength: int) -> str:
    base = _coltype_name(coltype)
    if base in ("CHAR", "VARCHAR", "NCHAR", "NVARCHAR", "LVARCHAR") and collength:
        # VARCHAR packs (min << 8) + max into collength.
        size = int(collength) % 256 if base in ("VARCHAR", "NVARCHAR") else int(collength)
        return f"{base}({size})"
    if base in ("DECIMAL", "MONEY") and collength:
        precision, scale = divmod(int(collength), 256)
        return f"{base}({precision},{scale})" if scale != 255 else f"{base}({precision})"
    return base


def _stats_type(type_name: str) -> str:
    base = (type_name or "").strip().lower()
    return _TYPE_ALIASES.get(base, base)


def _fmt_bytes(n: float) -> str:
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if n < 1024:
            return f"{n:.1f} {unit}" if n != int(n) else f"{int(n)} {unit}"
        n /= 1024
    return f"{n:.1f} PB"


def _strip(value: Any) -> Any:
    return value.strip() if isinstance(value, str) else value


class InformixConnector(BaseSQLColumnStatsMixin):
    """IBM Informix (over DRDA) — read-only by construction."""

    database_type = "informix"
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
            self._executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix="datalic-informix")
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
                logger.warning("[informix] close failed: %s", e, exc_info=True)
        if self._executor is not None:
            self._executor.shutdown(wait=False)
            self._executor = None

    async def test_connection(self) -> bool:
        """Return True when a trivial query round-trips."""
        try:
            await self._query("SELECT 1 FROM systables WHERE tabid = 1")
            return True
        except Exception as e:  # noqa: BLE001 — the answer is the boolean
            logger.warning("[informix] test_connection failed: %s", e, exc_info=True)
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
                logger.warning("[informix] rollback after statement failed: %s", e, exc_info=True)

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
            "SELECT DBINFO('version', 'full') AS v FROM systables WHERE tabid = 1",
        )
        return str(rows[0]["v"]) if rows else "Informix"

    async def list_databases(self) -> list[str]:
        """Databases on the server (``sysmaster:sysdatabases``)."""
        rows = await self._rows("SELECT name FROM sysmaster:sysdatabases ORDER BY name")
        return [r["name"] for r in rows if not str(r["name"]).startswith("sys")]

    async def list_schemas(self) -> list[str]:
        """Owners of user objects in the current database (Informix's schemas)."""
        rows = await self._rows(
            "SELECT DISTINCT owner FROM systables WHERE tabid >= ? ORDER BY owner",
            [FIRST_USER_TABID],
        )
        return [r["owner"] for r in rows]

    async def _list_objects(self, schema: str | None, tabtypes: tuple[str, ...]) -> list[dict[str, str]]:
        s = fold_ident(schema) if schema else self._schema
        validate_identifier(s, "schema name")
        marks = ", ".join("?" for _ in tabtypes)
        rows = await self._rows(
            f"SELECT tabname, tabtype FROM systables WHERE tabid >= ? AND owner = ? "
            f"AND tabtype IN ({marks}) ORDER BY tabname",
            [FIRST_USER_TABID, s, *tabtypes],
        )
        return [
            {
                "name": r["tabname"],
                "schema": s,
                "fully_qualified": f"{quote_ident(s)}.{quote_ident(r['tabname'])}",
                "table_type": _TABTYPES.get(r["tabtype"], "TABLE"),
            }
            for r in rows
        ]

    async def list_tables(self, schema: str | None = None) -> list[dict[str, str]]:
        """Tables (and synonyms) owned by ``schema``."""
        return await self._list_objects(schema, ("T", "S", "P", "E"))

    async def list_views(self, schema: str | None = None) -> list[dict[str, str]]:
        """Views owned by ``schema``."""
        return await self._list_objects(schema, ("V",))

    def _resolve(self, table: str, schema: str | None) -> tuple[str, str]:
        validate_identifier(table, "table name")
        s = fold_ident(schema) if schema else self._schema
        validate_identifier(s, "schema name")
        return fold_ident(table), s

    async def _table_meta(self, table: str, schema: str) -> dict[str, Any] | None:
        rows = await self._rows(
            "SELECT tabid, tabtype, nrows, npused, rowsize, created FROM systables "
            "WHERE tabname = ? AND owner = ?",
            [table, schema],
        )
        return rows[0] if rows else None

    async def _column_names(self, tabid: int) -> dict[int, str]:
        rows = await self._rows("SELECT colno, colname FROM syscolumns WHERE tabid = ?", [tabid])
        return {int(r["colno"]): r["colname"] for r in rows}

    @staticmethod
    def _parts(row: dict[str, Any], names: dict[int, str]) -> list[str]:
        out = []
        for i in range(1, 17):
            part = row.get(f"part{i}")
            if part:
                out.append(names.get(abs(int(part)), str(part)))
        return out

    async def _keys(self, tabid: int, names: dict[int, str]) -> list[dict[str, Any]]:
        parts = ", ".join(f"i.part{i}" for i in range(1, 17))
        rows = await self._rows(
            f"SELECT c.constrid, c.constrname, c.constrtype, {parts} "
            "FROM sysconstraints c JOIN sysindexes i ON i.idxname = c.idxname AND i.tabid = c.tabid "
            "WHERE c.tabid = ? AND c.constrtype IN ('P', 'U', 'R') ORDER BY c.constrname",
            [tabid],
        )
        for r in rows:
            r["columns"] = self._parts(r, names)
        return rows

    async def _foreign_keys(self, tabid: int, names: dict[int, str]) -> list[dict[str, Any]]:
        keys = await self._keys(tabid, names)
        fks = [k for k in keys if k["constrtype"] == "R"]
        if not fks:
            return []
        refs = await self._rows(
            "SELECT r.constrid, r.updrule, r.delrule, t.tabname AS ptabname, t.owner AS powner, "
            "p.tabid AS ptabid, p.idxname AS pidx "
            "FROM sysreferences r JOIN sysconstraints p ON p.constrid = r.primary "
            "JOIN systables t ON t.tabid = r.ptabid "
            "WHERE r.constrid IN (" + ", ".join("?" for _ in fks) + ")",
            [k["constrid"] for k in fks],
        )
        by_id = {r["constrid"]: r for r in refs}
        out = []
        for k in fks:
            ref = by_id.get(k["constrid"])
            if not ref:
                continue
            pnames = await self._column_names(int(ref["ptabid"]))
            pkeys = await self._rows(
                "SELECT " + ", ".join(f"part{i}" for i in range(1, 17))
                + " FROM sysindexes WHERE idxname = ? AND tabid = ?",
                [ref["pidx"], ref["ptabid"]],
            )
            out.append({
                "name": k["constrname"], "columns": k["columns"],
                "ref_table": ref["ptabname"], "ref_schema": ref["powner"],
                "ref_columns": self._parts(pkeys[0], pnames) if pkeys else [],
                "update_rule": _RULES.get(ref["updrule"]), "delete_rule": _RULES.get(ref["delrule"]),
            })
        return out

    async def describe_table(self, table: str, schema: str | None = None) -> SchemaResponse:
        """Columns with types, nullability, defaults, primary and foreign keys."""
        t, s = self._resolve(table, schema)
        meta = await self._table_meta(t, s)
        if meta is None:
            return SchemaResponse(name=t, database_type=self.database_type)
        tabid = int(meta["tabid"])
        cols = await self._rows(
            "SELECT colno, colname, coltype, collength FROM syscolumns WHERE tabid = ? ORDER BY colno",
            [tabid],
        )
        names = {int(c["colno"]): c["colname"] for c in cols}
        keys = await self._keys(tabid, names)
        pk_cols = {c for k in keys if k["constrtype"] == "P" for c in k["columns"]}
        fk_by_col = {}
        for fk in await self._foreign_keys(tabid, names):
            for col, ref in zip(fk["columns"], fk["ref_columns"]):
                fk_by_col[col] = f"{fk['ref_table']}.{ref}"
        defaults = {
            int(r["colno"]): r["default"]
            for r in await self._rows("SELECT colno, default FROM sysdefaults WHERE tabid = ?", [tabid])
        }
        columns = []
        for c in cols:
            native = _native_type(c["coltype"], c["collength"])
            base = native.split("(")[0].lower()
            columns.append(ColumnInfo(
                name=c["colname"],
                data_type=normalize_type(_TYPE_ALIASES.get(base, native)),
                native_type=native,
                nullable=int(c["coltype"]) < _NOT_NULL_FLAG,
                primary_key=c["colname"] in pk_cols,
                foreign_key=fk_by_col.get(c["colname"]),
                default_value=defaults.get(int(c["colno"])),
            ))
        nrows = meta["nrows"]
        return SchemaResponse(
            name=t, database_type=self.database_type, columns=columns,
            row_count=int(nrows) if nrows is not None else None,
            table_type="VIEW" if meta["tabtype"] == "V" else "TABLE",
        )

    async def get_constraints(self, table: str, schema: str | None = None) -> list[ConstraintInfo]:
        """Primary-key, unique, foreign-key and check constraints."""
        t, s = self._resolve(table, schema)
        meta = await self._table_meta(t, s)
        if meta is None:
            return []
        tabid = int(meta["tabid"])
        names = await self._column_names(tabid)
        out: list[ConstraintInfo] = []
        for k in await self._keys(tabid, names):
            if k["constrtype"] in ("P", "U"):
                out.append(ConstraintInfo(
                    name=k["constrname"], table=t, columns=k["columns"],
                    kind=CONSTRAINT_PRIMARY_KEY if k["constrtype"] == "P" else CONSTRAINT_UNIQUE,
                ))
        for fk in await self._foreign_keys(tabid, names):
            out.append(ConstraintInfo(
                name=fk["name"], kind=CONSTRAINT_FOREIGN_KEY, table=t, columns=fk["columns"],
                referenced_table=f"{fk['ref_schema']}.{fk['ref_table']}",
                referenced_columns=fk["ref_columns"],
                on_update=fk["update_rule"], on_delete=fk["delete_rule"],
            ))
        checks = await self._rows(
            "SELECT c.constrname, k.seqno, k.checktext FROM sysconstraints c "
            "JOIN syschecks k ON k.constrid = c.constrid AND k.type = 'T' "
            "WHERE c.tabid = ? AND c.constrtype = 'C' ORDER BY c.constrname, k.seqno",
            [tabid],
        )
        texts: dict[str, str] = {}
        for r in checks:
            texts[r["constrname"]] = texts.get(r["constrname"], "") + str(r["checktext"] or "")
        for name, text in texts.items():
            out.append(ConstraintInfo(name=name, kind=CONSTRAINT_CHECK, table=t,
                                      check_clause=text.strip()))
        return out

    async def get_indexes(self, table: str, schema: str | None = None) -> list[IndexInfo]:
        """Indexes with their columns (``sysindexes.part1..part16``)."""
        t, s = self._resolve(table, schema)
        meta = await self._table_meta(t, s)
        if meta is None:
            return []
        tabid = int(meta["tabid"])
        names = await self._column_names(tabid)
        parts = ", ".join(f"i.part{i}" for i in range(1, 17))
        rows = await self._rows(
            f"SELECT i.idxname, i.idxtype, i.clustered, c.constrtype, {parts} FROM sysindexes i "
            "LEFT JOIN sysconstraints c ON c.idxname = i.idxname AND c.tabid = i.tabid "
            "AND c.constrtype = 'P' WHERE i.tabid = ? ORDER BY i.idxname",
            [tabid],
        )
        return [
            IndexInfo(
                name=r["idxname"], table=t, columns=self._parts(r, names),
                index_type="clustered" if r["clustered"] == "C" else "btree",
                unique=r["idxtype"] == "U", primary=r["constrtype"] == "P",
            )
            for r in rows
        ]

    async def get_table_stats(self, table: str, schema: str | None = None) -> TableStats:
        """Row count (statistics), pages used and row size from ``systables``."""
        t, s = self._resolve(table, schema)
        meta = await self._table_meta(t, s)
        if meta is None:
            return TableStats(name=t)
        page_size = int(self.config.get("page_size", 2048))
        pages = int(meta["npused"] or 0)
        size = pages * page_size if pages else None
        return TableStats(
            name=t, row_count=int(meta["nrows"]) if meta["nrows"] is not None else None,
            total_size=_fmt_bytes(size) if size is not None else None, total_size_bytes=size,
            last_modified=None,
            extra={"npused": pages, "rowsize": meta["rowsize"],
                   "created": str(meta["created"]) if meta["created"] else None},
        )

    async def get_database_stats(self) -> DatabaseStats:
        """Database name, version, table count and open sessions."""
        version = await self.get_version()
        tables = await self._rows(
            "SELECT COUNT(*) AS n FROM systables WHERE tabid >= ? AND tabtype = 'T'",
            [FIRST_USER_TABID],
        )
        active = None
        try:
            sessions = await self._rows("SELECT COUNT(*) AS n FROM sysmaster:syssessions")
            active = int(sessions[0]["n"]) if sessions else None
        except Exception as e:  # noqa: BLE001 — sysmaster may be closed to the user
            logger.warning("[informix] session count unavailable: %s", e, exc_info=True)
        return DatabaseStats(
            database_name=str(self.config.get("database", "")), database_type=self.database_type,
            version=version, table_count=int(tables[0]["n"]) if tables else 0,
            active_connections=active,
        )

    async def get_running_queries(self) -> list[RunningQuery]:
        """Sessions with the statement each last ran (``sysmaster``)."""
        rows = await self._rows(
            "SELECT s.sid, s.username, q.sqs_dbname, q.sqs_statement "
            "FROM sysmaster:syssessions s JOIN sysmaster:syssqlstat q ON q.sqs_sessionid = s.sid "
            "ORDER BY s.sid",
        )
        return [
            RunningQuery(pid=str(r["sid"]), query=str(r["sqs_statement"] or "")[:500],
                         state="active", user=r["username"], database=r["sqs_dbname"])
            for r in rows
        ]

    async def get_slow_queries(self, limit: int = 10) -> list[SlowQuery]:
        """Slowest traced statements (``sysmaster:syssqltrace``; needs SQL tracing on)."""
        n = max(1, min(int(limit), 1000))
        rows = await self._rows(
            f"SELECT FIRST {n} sql_statement, sql_executions, sql_totaltime, sql_avgtime, "
            "sql_actualrows, sql_database FROM sysmaster:syssqltrace ORDER BY sql_avgtime DESC",
        )
        return [
            SlowQuery(
                query=str(r["sql_statement"] or "")[:500], calls=int(r["sql_executions"] or 0),
                avg_time_ms=float(r["sql_avgtime"] or 0) * 1000.0,
                total_time_ms=float(r["sql_totaltime"] or 0) * 1000.0,
                rows_returned=r["sql_actualrows"], database=r["sql_database"],
            )
            for r in rows
        ]

    async def introspect_scope(self) -> dict:
        """The current database and its owners (Informix's schemas)."""
        databases: list[dict[str, Any]] = []
        try:
            schemas = await self.list_schemas()
            databases.append({"name": str(self.config.get("database", "")),
                              "schema_count": len(schemas), "table_count": 0, "schemas": schemas})
        except Exception as e:  # noqa: BLE001 — scope discovery must not break connect
            logger.warning("[informix] introspect_scope failed: %s", e, exc_info=True)
        return {"databases": databases, "objects": []}

    # ------------------------------------------------------------------
    # Query execution
    # ------------------------------------------------------------------

    def enforce_read_only(self, query: str) -> None:
        """Raise ``ReadOnlyViolationError`` unless ``query`` is one Informix read."""
        raise_if_not_read_only(query)

    @staticmethod
    def _paged_sql(
        checked: InformixStatement, max_rows: int | None, order_by: str | None,
        direction: str, offset: int,
    ) -> str:
        body = checked.body
        if order_by or offset:
            head = "SELECT"
            if offset:
                head += f" SKIP {int(offset)}"
            if max_rows:
                head += f" FIRST {int(max_rows) + 1}"
            order = f" ORDER BY {quote_ident(order_by)} {direction}" if order_by else ""
            return f"{head} * FROM (\n{body}\n) dq{order}"
        if (
            max_rows and not checked.has_row_limit
            and isinstance(checked.statement.root, exp.Select)
            and _LEADING_SELECT_RE.match(body)
        ):
            # Informix caps rows in the projection clause: SELECT FIRST n ...
            return _LEADING_SELECT_RE.sub(f"SELECT FIRST {int(max_rows) + 1}", body, count=1)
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
        """Run one read-only statement; page / sort / cap it in Informix's spelling."""
        if not isinstance(query, str):
            raise ValueError("Informix requires a SQL query string")
        checked = enforce_informix_read_only(query)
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
            f"SELECT FIRST {int(limit)} * FROM {quote_ident(s)}.{quote_ident(t)}", max_rows=limit,
        )

    async def read_rows(
        self, table: str, limit: int, offset: int = 0,
        order_by: str | None = None, order_dir: str = "asc",
    ) -> QueryResponse:
        """Deterministic page of ``table`` (``SELECT SKIP m FIRST n``)."""
        t, s = self._resolve(table, None)
        clause = f" ORDER BY {quote_ident(order_by)} {_direction(order_dir)}" if order_by else ""
        return await self.execute(
            f"SELECT SKIP {int(offset)} FIRST {int(limit)} * FROM "
            f"{quote_ident(s)}.{quote_ident(t)}{clause}",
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
            raise ValueError("Informix requires a SQL query string")
        checked = enforce_informix_read_only(query)
        rows = await self._rows(f"SELECT COUNT(*) AS n FROM (\n{checked.body}\n) dq")
        return int(rows[0]["n"]) if rows else 0

    # ------------------------------------------------------------------
    # Column profiling (BaseSQLColumnStatsMixin hooks)
    # ------------------------------------------------------------------

    def _get_schema(self) -> str:
        return self._schema

    def _quote(self, identifier: str) -> str:
        return quote_ident(identifier)

    def _limit_clause(self, n: int) -> str:
        # Informix has no trailing row-limit clause (FIRST belongs in the
        # projection). The shared top-N query appends this text at the end,
        # so it is empty here and the driver fetch is capped instead.
        return ""

    def _build_top_values_query(self, qc: str, qt: str, limit: int = 20) -> str:
        return (
            f"SELECT FIRST {int(limit)} {self._cast_to_varchar(qc)} AS val, COUNT(*) AS cnt "
            f"FROM {qt} WHERE {qc} IS NOT NULL GROUP BY 1 ORDER BY 2 DESC"
        )

    def _avg_expression(self, col: str) -> str:
        return f"AVG(CAST({col} AS FLOAT))"

    def _stddev_expression(self, col: str) -> str:
        # Informix STDEV is the sample standard deviation.
        return f"STDEV({col})"

    def _cast_to_varchar(self, expr: str) -> str:
        return f"CAST({expr} AS LVARCHAR(256))"

    async def _get_columns(self, table: str, schema: str) -> list[dict[str, str]]:
        rows = await self._rows(
            "SELECT c.colname, c.coltype FROM syscolumns c JOIN systables t ON t.tabid = c.tabid "
            "WHERE t.tabname = ? AND t.owner = ? ORDER BY c.colno",
            [fold_ident(table), fold_ident(schema)],
        )
        return [{"column_name": r["colname"], "data_type": _stats_type(_coltype_name(r["coltype"]))}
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
            enforce_informix_read_only(
                f"SELECT 1 FROM {quote_ident(s)}.{quote_ident(t)} WHERE ({where_clause})"
            )
        envelope = await super().analyze_column(
            table=t, column=fold_ident(column), where_clause=where_clause, top_n=top_n, schema=s,
        )
        if envelope.get("top_values"):
            envelope["top_values"] = envelope["top_values"][:top_n]
        return envelope

    def classify_result_columns(self, columns: list, rows: list):
        """Chart-axis classification: the SQL-family default."""
        return classify_result_columns_sql(columns, rows)


_RULES = {"C": "CASCADE", "R": "RESTRICT", "N": "SET NULL", "D": "SET DEFAULT"}


__all__ = ["InformixConnector", "fold_ident", "quote_ident"]
