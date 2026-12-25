"""Apache Druid connector — Druid SQL over the HTTP API, read-only.

Druid exposes SQL as JSON over HTTP: ``POST /druid/v2/sql`` on the router
(default port 8888) or a broker (8082). The connector talks to it with
``httpx.AsyncClient`` directly — no JDBC/Avatica bridge — and asks for
``resultFormat="array"`` with the name and SQL-type header rows so column
order and types come back with every result.

Config::

    {
        "host": "druid.example.com",   # router or broker
        "port": 8888,
        "scheme": "https",             # "http" | "https"
        "user": "datalic_reader",      # optional (basic-security extension)
        "password": "...",
        "verify_ssl": true,
        "schema": "druid",             # default schema (datasources)
        "timeout_seconds": 120,        # per-query Druid context timeout
        "context": {}                  # extra Druid query context
    }

Read-only by construction: every user query passes the AST guard in
:mod:`datalic_druid.read_guard`; the connector only ever sends SELECT /
EXPLAIN PLAN FOR / INFORMATION_SCHEMA / sys reads; and the README tells
operators to give the Datalic user a READ-only role.
"""

from __future__ import annotations

import logging
import time
from typing import Any

import httpx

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

from datalic_druid.authoring import AUTHORING_GUIDANCE
from datalic_druid.read_guard import enforce_druid_read_only, raise_if_not_read_only


logger = logging.getLogger(__name__)

DEFAULT_SCHEMA = "druid"
SQL_PATH = "/druid/v2/sql"
STATUS_PATH = "/status"


class DruidQueryError(RuntimeError):
    """Druid refused or failed a SQL request; carries Druid's own message."""


def _quote(identifier: str) -> str:
    """Druid (Calcite) identifier quoting: ``"name"`` with ``"`` doubled."""
    return '"' + str(identifier).replace('"', '""') + '"'


def _param(value: Any) -> dict[str, Any]:
    """One Druid SQL dynamic parameter (``?`` placeholder) in API form."""
    if isinstance(value, bool):
        return {"type": "BOOLEAN", "value": value}
    if isinstance(value, int):
        return {"type": "BIGINT", "value": value}
    if isinstance(value, float):
        return {"type": "DOUBLE", "value": value}
    return {"type": "VARCHAR", "value": str(value)}


class DruidConnector(BaseSQLColumnStatsMixin):
    """Read-only Druid SQL connector (datasources, lookups, sys tables)."""

    database_type = "druid"
    authoring_guidance = AUTHORING_GUIDANCE

    def __init__(
        self, config: dict[str, Any], *, transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self.config = config or {}
        self._host = self.config.get("host", "localhost")
        self._port = int(self.config.get("port", 8888))
        self._scheme = (self.config.get("scheme") or "http").lower()
        if self._scheme not in ("http", "https"):
            raise ValueError(f"unknown scheme: {self._scheme!r} (expected 'http' or 'https')")
        self._user = self.config.get("user") or self.config.get("username")
        self._password = self.config.get("password")
        self._verify = bool(self.config.get("verify_ssl", True))
        self._schema = self.config.get("schema") or DEFAULT_SCHEMA
        self._timeout_s = int(self.config.get("timeout_seconds", 120))
        self._extra_context = dict(self.config.get("context") or {})
        self._transport = transport
        self._client: httpx.AsyncClient | None = None
        self._version: str | None = None

    # --- Connection -------------------------------------------------------

    async def connect(self) -> None:
        """Open the HTTP client and verify the cluster answers ``/status``."""
        if self._client is not None:
            return
        auth = httpx.BasicAuth(self._user, self._password or "") if self._user else None
        client = httpx.AsyncClient(
            base_url=f"{self._scheme}://{self._host}:{self._port}",
            auth=auth,
            verify=self._verify,
            timeout=httpx.Timeout(self._timeout_s + 10),
            transport=self._transport,
            headers={"User-Agent": "datalic-druid"},
        )
        try:
            resp = await client.get(STATUS_PATH)
            resp.raise_for_status()
            self._version = str((resp.json() or {}).get("version") or "") or None
        except Exception:
            await client.aclose()
            raise
        self._client = client

    async def disconnect(self) -> None:
        """Close the HTTP client."""
        if self._client is not None:
            await self._client.aclose()
            self._client = None

    async def test_connection(self) -> bool:
        """True when ``/status`` answers and ``SELECT 1`` runs."""
        try:
            await self.connect()
            _, _, rows = await self._sql("SELECT 1")
            return bool(rows)
        except Exception as e:
            logger.warning("[druid] test_connection failed: %s", e, exc_info=True)
            return False

    # --- Transport --------------------------------------------------------

    async def _sql(
        self,
        query: str,
        params: list[Any] | None = None,
        context: dict[str, Any] | None = None,
    ) -> tuple[list[str], list[str], list[list[Any]]]:
        """POST one SQL statement; return ``(columns, sql_types, rows)``.

        Internal: callers have already guarded user text. Druid answers
        ``resultFormat=array`` with the header rows first — column names,
        then SQL types — so both are peeled off the front.
        """
        await self.connect()
        assert self._client is not None
        ctx: dict[str, Any] = {"timeout": self._timeout_s * 1000}
        ctx.update(self._extra_context)
        if context:
            ctx.update(context)
        body: dict[str, Any] = {
            "query": query,
            "resultFormat": "array",
            "header": True,
            "sqlTypesHeader": True,
            "context": ctx,
        }
        if params:
            body["parameters"] = [_param(p) for p in params]
        resp = await self._client.post(SQL_PATH, json=body)
        if resp.status_code >= 400:
            raise DruidQueryError(_error_message(resp))
        payload = resp.json()
        if not isinstance(payload, list) or len(payload) < 2:
            raise DruidQueryError(f"unexpected Druid SQL response shape: {str(payload)[:200]}")
        columns = [str(c) for c in payload[0]]
        sql_types = [str(t) for t in payload[1]]
        return columns, sql_types, payload[2:]

    async def _dict_rows(
        self, query: str, params: list[Any] | None = None,
    ) -> list[dict[str, Any]]:
        columns, _, rows = await self._sql(query, params)
        return [dict(zip(columns, r)) for r in rows]

    # --- Introspection ----------------------------------------------------

    async def list_catalogs(self) -> list[str]:
        """Druid has one catalog (``druid``); read it from INFORMATION_SCHEMA."""
        rows = await self._dict_rows(
            "SELECT DISTINCT CATALOG_NAME AS c FROM INFORMATION_SCHEMA.SCHEMATA"
        )
        return sorted(str(r["c"]) for r in rows)

    async def list_schemas(self) -> list[str]:
        """Schemas: ``druid`` (datasources), ``lookup``, ``view``, ``sys``, ..."""
        rows = await self._dict_rows(
            "SELECT SCHEMA_NAME AS s FROM INFORMATION_SCHEMA.SCHEMATA ORDER BY SCHEMA_NAME"
        )
        return [str(r["s"]) for r in rows]

    async def _list_relations(self, schema: str | None, types: tuple[str, ...]) -> list[dict]:
        s = schema or self._schema
        placeholders = ", ".join("?" for _ in types)
        rows = await self._dict_rows(
            "SELECT TABLE_NAME AS n, TABLE_TYPE AS t FROM INFORMATION_SCHEMA.TABLES "
            f"WHERE TABLE_SCHEMA = ? AND TABLE_TYPE IN ({placeholders}) ORDER BY TABLE_NAME",
            [s, *types],
        )
        return [
            {
                "name": str(r["n"]),
                "schema": s,
                "table_type": "VIEW" if str(r["t"]).upper() == "VIEW" else "TABLE",
                "fully_qualified": f"{_quote(s)}.{_quote(str(r['n']))}",
            }
            for r in rows
        ]

    async def list_tables(self, schema: str | None = None) -> list[dict[str, str]]:
        """Datasources (and views) in ``schema`` with their quoted qualified name.

        Return-item shape:
            {"name": "<bare>", "schema": "<schema>", "table_type": "TABLE"|"VIEW",
             "fully_qualified": '"<schema>"."<bare>"'}
        """
        return await self._list_relations(schema, ("TABLE", "VIEW", "SYSTEM_TABLE"))

    async def list_views(self, schema: str | None = None) -> list[dict[str, str]]:
        """Views only (Druid's view-manager extension, usually schema ``view``)."""
        return await self._list_relations(schema, ("VIEW",))

    async def describe_table(self, table: str, schema: str | None = None) -> SchemaResponse:
        """Columns from INFORMATION_SCHEMA.COLUMNS; row count from sys.segments."""
        validate_identifier(table, "table name")
        s = schema or self._schema
        rows = await self._dict_rows(
            "SELECT COLUMN_NAME AS n, DATA_TYPE AS t, IS_NULLABLE AS nl "
            "FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? "
            "ORDER BY ORDINAL_POSITION",
            [s, table],
        )
        if not rows:
            raise ValueError(f"table not found: {s}.{table}")
        columns = [
            ColumnInfo(
                name=str(r["n"]),
                data_type=normalize_type(str(r["t"])),
                native_type=str(r["t"]),
                nullable=str(r.get("nl", "YES")).upper() == "YES",
                description="primary time column" if r["n"] == "__time" else None,
            )
            for r in rows
        ]
        stats = await self.get_table_stats(table, schema=s)
        return SchemaResponse(
            name=table, database_type=self.database_type, columns=columns,
            row_count=stats.row_count, total_size_bytes=stats.total_size_bytes,
            total_size=stats.total_size, table_type="TABLE",
        )

    # --- Query ------------------------------------------------------------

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
        """Run one read-only Druid SQL statement.

        Rows are capped server-side with Druid's ``sqlOuterLimit`` context
        (``max_rows + 1`` so truncation is detectable) — Druid never ships
        more than that over the wire. Grid sort/paging wraps the query as a
        subquery: Druid spells the tail ``ORDER BY ... LIMIT n OFFSET m``.
        """
        if not isinstance(query, str):
            raise ValueError("Druid requires a SQL query string")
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
            tail += f" LIMIT {int(max_rows) + 1}"
            if offset:
                tail += f" OFFSET {int(offset)}"
            run_query = f"SELECT * FROM ({run_query}){tail}"

        context: dict[str, Any] = {}
        if max_rows:
            context["sqlOuterLimit"] = int(max_rows) + 1
        if timeout_seconds:
            context["timeout"] = int(timeout_seconds) * 1000

        start = time.perf_counter()
        columns, _, raw = await self._sql(run_query, context=context)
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
        """``EXPLAIN PLAN FOR`` the guarded query. Druid has no EXPLAIN ANALYZE."""
        if not isinstance(query, str):
            raise ValueError("Druid requires a SQL query string for EXPLAIN")
        if analyze:
            raise ValueError("Druid has no EXPLAIN ANALYZE; use analyze=False")
        self.enforce_read_only(query)
        columns, _, rows = await self._sql(f"EXPLAIN PLAN FOR {query.rstrip().rstrip(';')}")
        if not rows:
            return ExplainResult(plan_text="")
        first = dict(zip(columns, rows[0]))
        plan_text = str(first.get("PLAN", rows[0][0]))
        plan_json = None
        try:
            import json

            parsed = json.loads(plan_text)
            plan_json = {"plan": parsed} if isinstance(parsed, list) else parsed
        except (ValueError, TypeError):
            pass
        return ExplainResult(plan_text=plan_text, plan_json=plan_json)

    # --- Metadata / stats -------------------------------------------------

    async def get_version(self) -> str:
        """Server version from ``/status``."""
        await self.connect()
        return f"Apache Druid {self._version}" if self._version else "Apache Druid (unknown version)"

    async def get_database_stats(self) -> DatabaseStats:
        """Datasource count plus total segment size from ``sys.segments``."""
        version = await self.get_version()
        tables = await self.list_tables(self._schema)
        size = None
        try:
            rows = await self._dict_rows(
                "SELECT SUM(\"size\") AS b FROM sys.segments WHERE is_active = 1"
            )
            size = int(rows[0]["b"]) if rows and rows[0]["b"] is not None else None
        except DruidQueryError as e:
            logger.warning("[druid] sys.segments size unavailable: %s", e)
        return DatabaseStats(
            database_name=self._schema, database_type=self.database_type, version=version,
            table_count=len(tables), total_size_bytes=size,
            total_size=_format_bytes(size) if size is not None else None,
            extra={"schema": self._schema},
        )

    async def get_table_stats(self, table: str, schema: str | None = None) -> TableStats:
        """Rows / bytes / segment count from ``sys.segments`` (no table scan).

        Only datasources have segments; for a view, lookup or sys table the
        stats are empty rather than an error.
        """
        validate_identifier(table, "table name")
        s = schema or self._schema
        if s != DEFAULT_SCHEMA:
            return TableStats(name=table, extra={"schema": s})
        try:
            rows = await self._dict_rows(
                "SELECT SUM(num_rows) AS r, SUM(\"size\") AS b, COUNT(*) AS n, "
                "MAX(\"end\") AS last_end FROM sys.segments "
                "WHERE datasource = ? AND is_active = 1",
                [table],
            )
        except DruidQueryError as e:
            logger.warning("[druid] sys.segments stats unavailable for %s: %s", table, e)
            return TableStats(name=table)
        r = rows[0] if rows else {}
        size = int(r["b"]) if r.get("b") is not None else None
        return TableStats(
            name=table,
            row_count=int(r["r"]) if r.get("r") is not None else None,
            total_size_bytes=size,
            total_size=_format_bytes(size) if size is not None else None,
            last_modified=r.get("last_end"),
            extra={"segment_count": int(r.get("n") or 0)},
        )

    def _fqn(self, table: str, schema: str | None = None) -> str:
        validate_identifier(table, "table name")
        s = schema or self._schema
        validate_identifier(s, "schema name")
        return f"{_quote(s)}.{_quote(table)}"

    async def sample(self, table: str, limit: int = 5) -> QueryResponse:
        """First ``limit`` rows (Druid scans are cheap with a LIMIT)."""
        return await self.execute(f"SELECT * FROM {self._fqn(table)} LIMIT {int(limit)}",
                                  max_rows=limit)

    async def read_rows(
        self, table: str, limit: int, offset: int = 0,
        order_by: str | None = None, order_dir: str = "asc",
    ) -> QueryResponse:
        """Deterministic preview read (SupportsRowRead).

        A plain Druid scan can only be ordered by ``__time``; ordering by
        another column is passed through and Druid's own error surfaces.
        """
        direction = (order_dir or "asc").lower()
        if direction not in ("asc", "desc"):
            raise ValueError(f"unknown sort direction: {order_dir!r} (expected 'asc' or 'desc')")
        order = ""
        if order_by:
            validate_identifier(order_by, "order_by column")
            order = f" ORDER BY {_quote(order_by)} {direction.upper()}"
        q = f"SELECT * FROM {self._fqn(table)}{order} LIMIT {int(limit)}"
        if offset:
            q += f" OFFSET {int(offset)}"
        return await self.execute(q, max_rows=limit)

    async def count_rows(self, table: str, schema: str | None = None) -> int:
        """Exact ``COUNT(*)`` (SupportsRowCount)."""
        rows = await self._dict_rows(f"SELECT COUNT(*) AS c FROM {self._fqn(table, schema)}")
        return int(rows[0]["c"]) if rows else 0

    async def count_query(self, query: str | dict | list) -> int:
        """Exact row count of a read query's result (SupportsQueryCount)."""
        if not isinstance(query, str):
            raise ValueError("Druid requires a SQL query string")
        self.enforce_read_only(query)
        inner = query.rstrip("; \n\t")
        rows = await self._dict_rows(f"SELECT COUNT(*) AS c FROM ({inner}) AS _c")
        return int(rows[0]["c"]) if rows else 0

    # --- BaseSQLColumnStatsMixin plumbing (analyze_column / column stats) ---

    async def _execute_stats_query(
        self, query: str, params: list | None = None,
    ) -> list[dict[str, Any]]:
        return await self._dict_rows(query, list(params) if params else None)

    def _get_schema(self) -> str:
        return self._schema

    def _quote(self, identifier: str) -> str:  # type: ignore[override]
        return _quote(identifier)

    async def _get_columns(self, table: str, schema: str) -> list[dict[str, str]]:
        return await self._dict_rows(
            "SELECT COLUMN_NAME AS column_name, DATA_TYPE AS data_type "
            "FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? "
            "ORDER BY ORDINAL_POSITION",
            [schema, table],
        )

    def _avg_expression(self, col: str) -> str:
        return f"AVG(CAST({col} AS DOUBLE))"

    def _stddev_expression(self, col: str) -> str:
        # STDDEV needs the druid-stats extension, which many clusters do not
        # load; an unknown function would fail the whole analyze_column
        # query. Report no stddev rather than fail the envelope.
        return "CAST(NULL AS DOUBLE)"

    # --- Chart-axis classification / read-only --------------------------

    def classify_result_columns(self, columns: list, rows: list):
        """Delegate to the SQL-family default."""
        return classify_result_columns_sql(columns, rows)

    def enforce_read_only(self, query: str) -> None:
        """Refuse anything but one read-only Druid statement (canonical error)."""
        raise_if_not_read_only(query)

    async def introspect_scope(self) -> dict:
        """Scope for access control: the schemas holding user data."""
        databases: list[dict[str, Any]] = []
        try:
            for s in await self.list_schemas():
                if s in ("INFORMATION_SCHEMA", "sys"):
                    continue
                databases.append({"name": s, "schema_count": 0, "table_count": 0})
        except Exception as e:
            logger.warning("druid introspect_scope failed: %s", e, exc_info=True)
        return {"databases": databases, "objects": []}


def _error_message(resp: httpx.Response) -> str:
    """Druid's error JSON → one readable line (falls back to the raw body)."""
    try:
        body = resp.json()
    except ValueError:
        return f"Druid HTTP {resp.status_code}: {resp.text[:300]}"
    if isinstance(body, dict):
        msg = body.get("errorMessage") or body.get("error") or str(body)
        cls = body.get("errorClass") or body.get("category")
        return f"Druid HTTP {resp.status_code}: {msg}" + (f" ({cls})" if cls else "")
    return f"Druid HTTP {resp.status_code}: {str(body)[:300]}"


def _format_bytes(n: int) -> str:
    size = float(n)
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if size < 1024:
            return f"{size:.1f} {unit}"
        size /= 1024
    return f"{size:.1f} PB"


# Re-exported so callers can run the guard without a connector instance.
__all__ = ["DruidConnector", "DruidQueryError", "enforce_druid_read_only"]
