"""HiveServer2-family connector — Apache Hive and Spark SQL, read-only.

Apache Hive's HiveServer2 and Spark's Thrift JDBC/ODBC server speak the
same Thrift protocol, so one driver (PyHive's sync DB-API, wrapped with
``asyncio.to_thread``) serves both keys:

* ``hive``  → :class:`HiveConnector`  (HiveQL, sqlglot ``hive`` dialect)
* ``spark`` → :class:`SparkConnector` (Spark SQL, sqlglot ``spark`` dialect)

:class:`SparkConnector` can also talk Spark Connect (gRPC, Spark 3.4+,
Databricks-free) with ``"transport": "connect"``; that path imports
``pyspark`` lazily and needs the ``datalic-hive[spark-connect]`` extra.

Config::

    {
        "host": "hs2.example.com",
        "port": 10000,                 # 15002 for Spark Connect
        "user": "datalic_reader",
        "password": "...",             # LDAP / CUSTOM auth only
        "auth": "NONE",                # NONE | NOSASL | LDAP | CUSTOM | KERBEROS
        "kerberos_service_name": "hive",
        "transport_mode": "binary",    # binary | http   (HiveServer2 transport)
        "use_ssl": false,              # http mode: https; connect: use_ssl=true
        "ssl_cert": null,              # http mode: CERT_NONE | CERT_OPTIONAL | CERT_REQUIRED
        "schema": "default",           # default database
        "configuration": {},           # extra HiveServer2 session conf
        "transport": "thrift",         # spark key only: thrift | connect
        "token": null                  # spark connect bearer token
    }

Read-only by construction: every user query passes the AST guard in
:mod:`datalic_hive.read_guard`; the connector itself only sends SELECT /
SHOW / DESCRIBE / EXPLAIN; the README tells operators to grant the Datalic
user SELECT only (Ranger or SQL-standard authorization).
"""

from __future__ import annotations

import asyncio
import logging
import re
import time
from collections.abc import Callable
from typing import Any

from datalic_db_core import (
    BaseSQLColumnStatsMixin,
    ColumnInfo,
    DatabaseStats,
    ExplainResult,
    QueryResponse,
    SchemaResponse,
    TableStats,
    classify_result_columns_sql,
    normalize_type,
)
from datalic_db_core.security import validate_identifier

from datalic_hive.authoring import (
    HIVE_AUTHORING_GUIDANCE,
    IMPALA_AUTHORING_GUIDANCE,
    SPARK_AUTHORING_GUIDANCE,
)
from datalic_hive.read_guard import raise_if_not_read_only


logger = logging.getLogger(__name__)

_AUTH_MODES = ("NONE", "NOSASL", "LDAP", "CUSTOM", "KERBEROS")
_PASSWORD_AUTH = ("LDAP", "CUSTOM")
_STATS_LINE_RE = re.compile(r"(\d+)\s+bytes(?:,\s*(\d+)\s+rows)?", re.IGNORECASE)
_VERSION_RE = re.compile(r"^\s*([0-9][\w.\-]*)")


class HiveQueryError(RuntimeError):
    """HiveServer2 / Spark refused or failed a statement."""


def _quote(identifier: str) -> str:
    """HiveQL / Spark SQL identifier quoting: ```name``` with ````` doubled."""
    return "`" + str(identifier).replace("`", "``") + "`"


class HiveConnector(BaseSQLColumnStatsMixin):
    """Read-only Apache Hive connector over HiveServer2 (PyHive)."""

    database_type = "hive"
    product_name = "Apache Hive"
    authoring_guidance = HIVE_AUTHORING_GUIDANCE
    default_port = 10000
    default_catalog = "hive"
    #: True when the dialect refuses OFFSET without ORDER BY (Impala); paging then orders by column 1.
    _offset_needs_order = False

    def __init__(
        self,
        config: dict[str, Any],
        *,
        connection_factory: Callable[..., Any] | None = None,
        session_factory: Callable[[str], Any] | None = None,
    ) -> None:
        self.config = config or {}
        self._transport = (self.config.get("transport") or "thrift").lower()
        if self._transport not in self._supported_transports():
            raise ValueError(
                f"unknown transport for {self.database_type}: {self._transport!r} "
                f"(expected one of {self._supported_transports()})"
            )
        self._host = self.config.get("host", "localhost")
        default_port = 15002 if self._transport == "connect" else self.default_port
        self._port = int(self.config.get("port") or default_port)
        self._user = self.config.get("user") or self.config.get("username")
        self._password = self.config.get("password")
        self._auth = (self.config.get("auth") or ("LDAP" if self._password else "NONE")).upper()
        if self._auth not in _AUTH_MODES:
            raise ValueError(f"unknown auth mode: {self._auth!r} (expected one of {_AUTH_MODES})")
        self._mode = (self.config.get("transport_mode") or "binary").lower()
        if self._mode not in ("binary", "http"):
            raise ValueError(f"unknown transport_mode: {self._mode!r} (expected 'binary' or 'http')")
        self._use_ssl = bool(self.config.get("use_ssl", False))
        self._schema = self.config.get("schema") or self.config.get("database") or "default"
        self._connection_factory = connection_factory
        self._session_factory = session_factory
        self._conn: Any | None = None      # PyHive DB-API connection (thrift)
        self._session: Any | None = None   # SparkSession (connect)
        # One HiveServer2 session runs one statement at a time; serialise.
        self._lock = asyncio.Lock()

    # --- dialect hooks (overridden by SparkConnector) -----------------------

    @classmethod
    def _supported_transports(cls) -> tuple[str, ...]:
        return ("thrift",)

    def _session_configuration(self) -> dict[str, str]:
        # Without this Hive prefixes every result column with its table
        # ("t.col"), which breaks column lookups by name.
        conf = {"hive.resultset.use.unique.column.names": "false"}
        conf.update({str(k): str(v) for k, v in (self.config.get("configuration") or {}).items()})
        return conf

    def _limit_offset(self, limit: int, offset: int) -> str:
        """HiveQL paging: ``LIMIT <offset>, <n>`` (no OFFSET keyword)."""
        if offset:
            return f" LIMIT {int(offset)}, {int(limit)}"
        return f" LIMIT {int(limit)}"

    # --- Connection --------------------------------------------------------

    def _thrift_kwargs(self) -> dict[str, Any]:
        kwargs: dict[str, Any] = {
            "host": self._host,
            "port": self._port,
            "username": self._user,
            "database": self._schema,
            "configuration": self._session_configuration(),
        }
        if self._mode == "http":
            kwargs["scheme"] = "https" if self._use_ssl else "http"
            if self._password:
                kwargs["password"] = self._password
            if self.config.get("ssl_cert"):
                kwargs["ssl_cert"] = self.config["ssl_cert"]
        else:
            kwargs["auth"] = self._auth
            if self._auth in _PASSWORD_AUTH:
                kwargs["password"] = self._password or ""
            if self._auth == "KERBEROS":
                kwargs["kerberos_service_name"] = self.config.get("kerberos_service_name", "hive")
        return kwargs

    def _open_thrift(self) -> Any:
        factory = self._connection_factory
        if factory is None:
            from pyhive import hive

            factory = hive.connect
        return factory(**self._thrift_kwargs())

    async def connect(self) -> None:
        """Open the HiveServer2 session and verify it with ``SELECT 1``."""
        if self._conn is not None or self._session is not None:
            return
        async with self._lock:
            if self._conn is not None or self._session is not None:
                return
            if self._transport == "connect":
                self._session = await asyncio.to_thread(self._open_connect)
                await asyncio.to_thread(self._connect_run, "SELECT 1", None)
            else:
                self._conn = await asyncio.to_thread(self._open_thrift)
                await asyncio.to_thread(self._thrift_run, "SELECT 1", None)

    def _open_connect(self) -> Any:  # pragma: no cover — only SparkConnector
        raise ValueError(f"{self.database_type} has no Spark Connect transport")

    async def disconnect(self) -> None:
        """Close the session."""
        async with self._lock:
            if self._conn is not None:
                conn, self._conn = self._conn, None
                await asyncio.to_thread(conn.close)
            if self._session is not None:
                session, self._session = self._session, None
                await asyncio.to_thread(session.stop)

    async def test_connection(self) -> bool:
        """True when the server answers ``SELECT 1``."""
        try:
            await self.connect()
            _, rows = await self._run("SELECT 1")
            return bool(rows)
        except Exception as e:
            logger.warning("[%s] test_connection failed: %s", self.database_type, e, exc_info=True)
            return False

    # --- Transport ---------------------------------------------------------

    def _thrift_run(self, sql: str, limit: int | None) -> tuple[list[str], list[tuple]]:
        cur = self._conn.cursor()
        try:
            cur.execute(sql)
            columns = [str(d[0]) for d in (cur.description or [])]
            rows = cur.fetchmany(limit) if limit else cur.fetchall()
            return columns, [tuple(r) for r in rows]
        finally:
            try:
                cur.close()
            except Exception as e:  # noqa: BLE001 — a close failure must not mask the result
                logger.warning("[%s] cursor close failed: %s", self.database_type, e)

    def _connect_run(self, sql: str, limit: int | None) -> tuple[list[str], list[tuple]]:
        df = self._session.sql(sql)
        if limit:
            df = df.limit(limit)
        rows = df.collect()
        return list(df.columns), [tuple(r) for r in rows]

    async def _run(self, sql: str, limit: int | None = None) -> tuple[list[str], list[tuple]]:
        """Run one statement the connector composed or already guarded.

        ``limit`` caps rows fetched from the server (DB-API ``fetchmany`` /
        DataFrame ``limit``) so a huge result never crosses the wire.
        """
        await self.connect()
        fn = self._connect_run if self._transport == "connect" else self._thrift_run
        async with self._lock:
            try:
                return await asyncio.to_thread(fn, sql, limit)
            except Exception as e:
                if self._transport != "connect" and _is_lost_session(e):
                    # The server restarted or dropped the socket: open a new session once and
                    # retry. Without this every later call failed with "TSocket read 0 bytes".
                    logger.warning("[%s] session lost (%s); reconnecting", self.database_type, _one_line(e))
                    try:
                        old, self._conn = self._conn, None
                        if old is not None:
                            try:
                                await asyncio.to_thread(old.close)
                            except Exception as ce:  # noqa: BLE001 — the old socket is already dead
                                logger.warning("[%s] closing the lost session failed: %s", self.database_type, ce)
                        self._conn = await asyncio.to_thread(self._open_thrift)
                        return await asyncio.to_thread(fn, sql, limit)
                    except Exception as e2:
                        raise HiveQueryError(f"{self.product_name}: {_one_line(e2)}") from e2
                raise HiveQueryError(f"{self.product_name}: {_one_line(e)}") from e

    async def _dict_rows(self, sql: str) -> list[dict[str, Any]]:
        columns, rows = await self._run(sql)
        return [dict(zip(columns, r)) for r in rows]

    # --- Introspection -----------------------------------------------------

    async def list_catalogs(self) -> list[str]:
        """``SHOW CATALOGS`` where supported (Spark 3.4+); else the default catalog."""
        try:
            _, rows = await self._run("SHOW CATALOGS")
            names = sorted(str(r[0]) for r in rows if r and r[0])
            if names:
                return names
        except HiveQueryError as e:
            logger.info("[%s] SHOW CATALOGS unsupported, using default: %s", self.database_type, e)
        return [self.default_catalog]

    async def list_schemas(self) -> list[str]:
        """Databases (``SHOW DATABASES``)."""
        _, rows = await self._run("SHOW DATABASES")
        return sorted(str(r[0]) for r in rows if r and r[0])

    @staticmethod
    def _names_from_show(columns: list[str], rows: list[tuple], key: str) -> list[str]:
        """Pick names out of SHOW TABLES / SHOW VIEWS output.

        Hive answers one column (``tab_name``); Spark answers
        ``(namespace, tableName|viewName, isTemporary)`` — temporary views
        are session-local and skipped.
        """
        lowered = [c.lower() for c in columns]
        idx = lowered.index(key.lower()) if key.lower() in lowered else 0
        tmp = lowered.index("istemporary") if "istemporary" in lowered else None
        out = []
        for r in rows:
            if tmp is not None and r[tmp] in (True, "true"):
                continue
            out.append(str(r[idx]))
        return out

    async def list_views(self, schema: str | None = None) -> list[dict[str, str]]:
        """Views in ``schema`` (``SHOW VIEWS IN``; empty where unsupported)."""
        s = schema or self._schema
        validate_identifier(s, "schema name")
        try:
            columns, rows = await self._run(f"SHOW VIEWS IN {_quote(s)}")
        except HiveQueryError as e:
            logger.info("[%s] SHOW VIEWS unsupported: %s", self.database_type, e)
            return []
        return [self._relation(s, n, "VIEW") for n in sorted(
            self._names_from_show(columns, rows, "viewName"))]

    def _relation(self, schema: str, name: str, table_type: str) -> dict[str, str]:
        return {
            "name": name, "schema": schema, "table_type": table_type,
            "fully_qualified": f"{_quote(schema)}.{_quote(name)}",
        }

    async def list_tables(self, schema: str | None = None) -> list[dict[str, str]]:
        """Tables and views in ``schema`` with their backtick-qualified name.

        Return-item shape:
            {"name": "<bare>", "schema": "<db>", "table_type": "TABLE"|"VIEW",
             "fully_qualified": "`<db>`.`<bare>`"}
        """
        s = schema or self._schema
        validate_identifier(s, "schema name")
        columns, rows = await self._run(f"SHOW TABLES IN {_quote(s)}")
        names = sorted(self._names_from_show(columns, rows, "tableName"))
        views = {v["name"] for v in await self.list_views(s)}
        return [self._relation(s, n, "VIEW" if n in views else "TABLE") for n in names]

    def _fqn(self, table: str, schema: str | None = None) -> str:
        validate_identifier(table, "table name")
        s = schema or self._schema
        validate_identifier(s, "schema name")
        return f"{_quote(s)}.{_quote(table)}"

    async def _describe_rows(self, table: str, schema: str | None) -> list[tuple]:
        _, rows = await self._run(f"DESCRIBE {self._fqn(table, schema)}")
        return rows

    @staticmethod
    def _split_describe(rows: list[tuple]) -> tuple[list[tuple[str, str, Any]], set[str]]:
        """Split DESCRIBE output into (columns, partition column names).

        The column list ends at the first blank or ``#`` row; after
        ``# Partition Information`` (and its ``# col_name`` header) come
        the partition columns.
        """
        cols: list[tuple[str, str, Any]] = []
        parts: set[str] = set()
        section = "cols"
        for r in rows:
            name = (str(r[0]) if r and r[0] is not None else "").strip()
            if section == "cols":
                if not name or name.startswith("#"):
                    section = "after"
                else:
                    cols.append((name, str(r[1] or "").strip(), r[2] if len(r) > 2 else None))
                    continue
            if name.lower() == "# partition information":
                section = "parts"
                continue
            if section == "parts":
                if name.startswith("#"):
                    continue
                if not name:
                    section = "after"
                    continue
                parts.add(name)
        return cols, parts

    async def describe_table(self, table: str, schema: str | None = None) -> SchemaResponse:
        """Columns from ``DESCRIBE``; row count from metastore stats only (no scan)."""
        s = schema or self._schema
        cols, parts = self._split_describe(await self._describe_rows(table, s))
        if not cols:
            raise ValueError(f"table not found or has no columns: {s}.{table}")
        columns = [
            ColumnInfo(
                name=name, data_type=normalize_type(native), native_type=native,
                description=(comment or None) if name not in parts
                else ("partition column" + (f"; {comment}" if comment else "")),
            )
            for name, native, comment in cols
        ]
        params = await self._table_params(table, s)
        views = {v["name"] for v in await self.list_views(s)}
        return SchemaResponse(
            name=table, database_type=self.database_type, columns=columns,
            row_count=params.get("numRows"), total_size_bytes=params.get("totalSize"),
            table_type="VIEW" if table in views else "TABLE",
        )

    # --- Query -------------------------------------------------------------

    async def execute_query(self, *args: Any, **kwargs: Any) -> QueryResponse:
        """Legacy alias for :meth:`execute`."""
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
        """Run one read-only statement; fetch at most ``max_rows + 1`` rows.

        Grid sort/paging wraps the query as an aliased subquery (HiveQL
        requires the alias) and appends the dialect's paging tail.
        ``timeout_seconds`` is not enforceable per statement over
        HiveServer2; the server-side ``hive.server2.idle.operation.timeout``
        applies.
        """
        if not isinstance(query, str):
            raise ValueError(f"{self.product_name} requires a SQL query string")
        self.enforce_read_only(query)
        direction = (order_dir or "asc").lower()
        if direction not in ("asc", "desc"):
            raise ValueError(f"unknown sort direction: {order_dir!r} (expected 'asc' or 'desc')")

        run_query = query.rstrip().rstrip(";")
        if order_by or offset:
            tail = ""
            if order_by:
                validate_identifier(order_by, "order_by column")
                tail += f" ORDER BY {_quote(order_by)} {direction.upper()}"
            elif offset and self._offset_needs_order:
                tail += " ORDER BY 1"
            tail += self._limit_offset(int(max_rows) + 1, int(offset))
            run_query = f"SELECT * FROM ({run_query}) _q{tail}"

        start = time.perf_counter()
        columns, raw = await self._run(run_query, limit=int(max_rows) + 1 if max_rows else None)
        elapsed = int((time.perf_counter() - start) * 1000)
        truncated = bool(max_rows) and len(raw) > max_rows
        if truncated:
            raw = raw[:max_rows]
        rows = [dict(zip(columns, r)) for r in raw]
        return QueryResponse(
            columns=columns, rows=rows, row_count=len(rows), execution_time_ms=elapsed,
            database_type=self.database_type, query=query, truncated=truncated,
        )

    async def explain(self, query: str | dict | list, analyze: bool = False) -> ExplainResult:
        """``EXPLAIN`` the guarded query (plan only — nothing executes)."""
        if not isinstance(query, str):
            raise ValueError(f"{self.product_name} requires a SQL query string for EXPLAIN")
        if analyze:
            raise ValueError(f"{self.product_name}: EXPLAIN ANALYZE executes the query; refused")
        self.enforce_read_only(query)
        _, rows = await self._run(f"EXPLAIN {query.rstrip().rstrip(';')}")
        return ExplainResult(plan_text="\n".join(str(r[0]) for r in rows if r))

    # --- Metadata / stats --------------------------------------------------

    async def get_version(self) -> str:
        """``SELECT version()`` → ``"<product> <x.y.z>"``."""
        try:
            _, rows = await self._run("SELECT version()")
            raw = str(rows[0][0]) if rows else ""
        except HiveQueryError as e:
            logger.info("[%s] version() unavailable: %s", self.database_type, e)
            raw = ""
        m = _VERSION_RE.match(raw)
        return f"{self.product_name} {m.group(1)}" if m else f"{self.product_name} (unknown version)"

    async def get_database_stats(self) -> DatabaseStats:
        """Version plus the table count of the default database."""
        return DatabaseStats(
            database_name=self._schema, database_type=self.database_type,
            version=await self.get_version(), table_count=len(await self.list_tables()),
            extra={"schema": self._schema, "transport": self._transport},
        )

    async def _table_params(self, table: str, schema: str | None) -> dict[str, int]:
        """Metastore stats from ``DESCRIBE FORMATTED`` (no table scan).

        Hive reports ``numRows`` / ``totalSize`` / ``rawDataSize`` /
        ``numFiles`` as table parameters; Spark reports a ``Statistics``
        row such as ``"864 bytes, 3 rows"`` (rows only after ANALYZE).
        """
        try:
            _, rows = await self._run(f"DESCRIBE FORMATTED {self._fqn(table, schema)}")
        except HiveQueryError as e:
            logger.warning("[%s] DESCRIBE FORMATTED failed for %s: %s",
                           self.database_type, table, e)
            return {}
        out: dict[str, int] = {}
        for r in rows:
            cells = [(str(c).strip() if c is not None else "") for c in r]
            if cells and cells[0] == "Statistics" and len(cells) > 1:
                m = _STATS_LINE_RE.search(cells[1])
                if m:
                    out.setdefault("totalSize", int(m.group(1)))
                    if m.group(2) is not None:
                        out.setdefault("numRows", int(m.group(2)))
                continue
            for i, c in enumerate(cells[:-1]):
                if c in ("numRows", "totalSize", "rawDataSize", "numFiles"):
                    try:
                        out.setdefault(c, int(cells[i + 1]))
                    except ValueError:
                        pass
        return out

    async def get_table_stats(self, table: str, schema: str | None = None) -> TableStats:
        """Metastore stats; exact ``COUNT(*)`` when the metastore has no row count.

        A Hive ``numRows`` of 0 next to a non-zero ``totalSize`` means the
        stats were never computed, so it is treated as missing.
        """
        params = await self._table_params(table, schema)
        row_count = params.get("numRows")
        source = "metastore"
        if row_count is None or row_count < 0 or (row_count == 0 and params.get("totalSize")):
            row_count = await self.count_rows(table, schema)
            source = "count"
        size = params.get("totalSize")
        return TableStats(
            name=table, row_count=row_count, total_size_bytes=size,
            total_size=_format_bytes(size) if size is not None else None,
            extra={"row_count_source": source,
                   **{k: v for k, v in params.items() if k in ("numFiles", "rawDataSize")}},
        )

    async def sample(self, table: str, limit: int = 5) -> QueryResponse:
        """First ``limit`` rows."""
        return await self.execute(f"SELECT * FROM {self._fqn(table)} LIMIT {int(limit)}",
                                  max_rows=limit)

    async def read_rows(
        self, table: str, limit: int, offset: int = 0,
        order_by: str | None = None, order_dir: str = "asc",
    ) -> QueryResponse:
        """Deterministic preview read (SupportsRowRead)."""
        direction = (order_dir or "asc").lower()
        if direction not in ("asc", "desc"):
            raise ValueError(f"unknown sort direction: {order_dir!r} (expected 'asc' or 'desc')")
        order = ""
        if order_by:
            validate_identifier(order_by, "order_by column")
            order = f" ORDER BY {_quote(order_by)} {direction.upper()}"
        elif offset and self._offset_needs_order:
            order = " ORDER BY 1"
        q = f"SELECT * FROM {self._fqn(table)}{order}{self._limit_offset(limit, offset)}"
        return await self.execute(q, max_rows=limit)

    async def count_rows(self, table: str, schema: str | None = None) -> int:
        """Exact ``COUNT(*)`` (SupportsRowCount)."""
        _, rows = await self._run(f"SELECT COUNT(*) FROM {self._fqn(table, schema)}")
        return int(rows[0][0]) if rows else 0

    async def count_query(self, query: str | dict | list) -> int:
        """Exact row count of a read query's result (SupportsQueryCount)."""
        if not isinstance(query, str):
            raise ValueError(f"{self.product_name} requires a SQL query string")
        self.enforce_read_only(query)
        inner = query.rstrip("; \n\t")
        _, rows = await self._run(f"SELECT COUNT(*) FROM ({inner}) _c")
        return int(rows[0][0]) if rows else 0

    # --- BaseSQLColumnStatsMixin plumbing (analyze_column / column stats) ----

    async def _execute_stats_query(
        self, query: str, params: list | None = None,
    ) -> list[dict[str, Any]]:
        if params:
            raise ValueError("HiveServer2 stats queries take no bound parameters")
        return await self._dict_rows(query)

    def _get_schema(self) -> str:
        return self._schema

    def _quote(self, identifier: str) -> str:  # type: ignore[override]
        return _quote(identifier)

    async def _get_columns(self, table: str, schema: str) -> list[dict[str, str]]:
        cols, _ = self._split_describe(await self._describe_rows(table, schema))
        return [{"column_name": n, "data_type": t} for n, t, _ in cols]

    def _avg_expression(self, col: str) -> str:
        return f"AVG(CAST({col} AS DOUBLE))"

    def _stddev_expression(self, col: str) -> str:
        # Hive's bare STDDEV is the POPULATION stddev; the envelope documents
        # sample stddev, which both dialects spell STDDEV_SAMP.
        return f"STDDEV_SAMP({col})"

    def _cast_to_varchar(self, expr: str) -> str:
        return f"CAST({expr} AS STRING)"

    # --- Chart-axis classification / read-only ----------------------------

    def classify_result_columns(self, columns: list, rows: list):
        """Delegate to the SQL-family default."""
        return classify_result_columns_sql(columns, rows)

    def enforce_read_only(self, query: str) -> None:
        """Refuse anything but one read-only statement (canonical error)."""
        raise_if_not_read_only(query, dialect=self.database_type)

    async def introspect_scope(self) -> dict:
        """Scope for access control: the databases."""
        databases: list[dict[str, Any]] = []
        try:
            for s in await self.list_schemas():
                databases.append({"name": s, "schema_count": 0, "table_count": 0})
        except Exception as e:
            logger.warning("%s introspect_scope failed: %s", self.database_type, e,
                           exc_info=True)
        return {"databases": databases, "objects": []}


class SparkConnector(HiveConnector):
    """Spark SQL via the Spark Thrift Server (HiveServer2 protocol) or Spark Connect.

    Thin subclass in the one-package-many-keys pattern: same driver and
    flow, Spark dialect hooks (sqlglot ``spark`` guard, ``LIMIT n OFFSET m``
    paging, ``spark_catalog`` default) plus the optional Spark Connect
    transport.
    """

    database_type = "spark"
    product_name = "Apache Spark"
    authoring_guidance = SPARK_AUTHORING_GUIDANCE
    default_catalog = "spark_catalog"

    @classmethod
    def _supported_transports(cls) -> tuple[str, ...]:
        return ("thrift", "connect")

    def _session_configuration(self) -> dict[str, str]:
        return {str(k): str(v) for k, v in (self.config.get("configuration") or {}).items()}

    def _limit_offset(self, limit: int, offset: int) -> str:
        """Spark SQL paging: ``LIMIT n OFFSET m`` (OFFSET needs Spark 3.4+)."""
        tail = f" LIMIT {int(limit)}"
        if offset:
            tail += f" OFFSET {int(offset)}"
        return tail

    def connect_url(self) -> str:
        """The ``sc://`` URL for Spark Connect (token / user / TLS as URL params)."""
        params = []
        if self._use_ssl or self.config.get("token"):
            params.append("use_ssl=true")
        if self.config.get("token"):
            params.append(f"token={self.config['token']}")
        if self._user:
            params.append(f"user_id={self._user}")
        suffix = "/;" + ";".join(params) if params else ""
        return f"sc://{self._host}:{self._port}{suffix}"

    def _open_connect(self) -> Any:
        factory = self._session_factory
        if factory is None:
            try:
                from pyspark.sql import SparkSession
            except ImportError as e:
                raise HiveQueryError(
                    "Spark Connect needs pyspark: pip install 'datalic-hive[spark-connect]'"
                ) from e

            def factory(url: str) -> Any:
                return SparkSession.builder.remote(url).getOrCreate()

        session = factory(self.connect_url())
        if self._schema and self._schema != "default":
            session.catalog.setCurrentDatabase(self._schema)
        return session


class ImpalaConnector(HiveConnector):
    """Apache Impala via its HiveServer2 port (21050), same driver and flow as Hive.

    Dialect hooks: sqlglot ``hive`` parse in the guard (Impala SQL is HiveQL
    family), ``LIMIT n OFFSET m`` paging with an ORDER BY (Impala refuses OFFSET
    without one), no default session conf, NOSASL when no password is given
    (Impala's default for an unsecured HiveServer2 port), and the
    ``impalad version x.y.z`` string from ``version()``.
    """

    database_type = "impala"
    product_name = "Apache Impala"
    authoring_guidance = IMPALA_AUTHORING_GUIDANCE
    default_port = 21050
    default_catalog = "impala"
    _offset_needs_order = True

    def __init__(self, config: dict[str, Any], **kwargs: Any) -> None:
        config = dict(config or {})
        if not config.get("auth") and not config.get("password"):
            config["auth"] = "NOSASL"
        config.setdefault("kerberos_service_name", "impala")
        super().__init__(config, **kwargs)

    def _session_configuration(self) -> dict[str, str]:
        return {str(k): str(v) for k, v in (self.config.get("configuration") or {}).items()}

    def _limit_offset(self, limit: int, offset: int) -> str:
        """Impala paging: ``LIMIT n OFFSET m`` (the caller has added an ORDER BY)."""
        tail = f" LIMIT {int(limit)}"
        if offset:
            tail += f" OFFSET {int(offset)}"
        return tail

    async def get_version(self) -> str:
        """``Apache Impala <x.y.z>`` from ``version()`` (``impalad version 4.4.1-RELEASE ...``)."""
        try:
            _, rows = await self._run("SELECT version()")
            raw = str(rows[0][0]) if rows else ""
        except HiveQueryError as e:
            logger.info("[impala] version() unavailable: %s", e)
            raw = ""
        m = re.search(r"version\s+([0-9][\w.\-]*)", raw)
        return f"{self.product_name} {m.group(1)}" if m else f"{self.product_name} (unknown version)"


def _is_lost_session(e: BaseException) -> bool:
    """True when ``e`` means the HiveServer2 socket or session is gone (not a query error)."""
    name = type(e).__name__
    text = str(e)
    return (name in ("TTransportException", "EOFError", "BrokenPipeError", "ConnectionResetError")
            or isinstance(e, (ConnectionError, EOFError))
            or "TSocket read 0 bytes" in text or "Invalid SessionHandle" in text or "Invalid session" in text)


def _one_line(e: BaseException) -> str:
    text = str(getattr(e, "args", [e])[0] if getattr(e, "args", None) else e)
    # HiveServer2 errors are long Thrift structs; keep the useful head.
    m = re.search(r"errorMessage='([^']*)'", text) or re.search(r'errorMessage="([^"]*)"', text)
    return (m.group(1) if m else " ".join(text.split()))[:500]


def _format_bytes(n: int) -> str:
    size = float(n)
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if size < 1024:
            return f"{size:.1f} {unit}"
        size /= 1024
    return f"{size:.1f} PB"


__all__ = ["HiveConnector", "HiveQueryError", "ImpalaConnector", "SparkConnector"]
