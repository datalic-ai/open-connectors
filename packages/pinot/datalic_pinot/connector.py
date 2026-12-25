"""Apache Pinot connector — Pinot SQL over the broker HTTP API, read-only.

Pinot splits its surface in two:

* the **broker** (default port 8099) runs SQL: ``POST /query/sql`` with
  ``{"sql": ..., "queryOptions": "k=v;k=v"}`` and answers
  ``{"resultTable": {"dataSchema": {...}, "rows": [...]}, "exceptions": [...]}``
  — query errors come back as HTTP 200 with a non-empty ``exceptions`` list;
* the **controller** (default port 9000) owns metadata: ``GET /tables``,
  ``GET /tables/{t}/schema``, ``GET /tables/{t}/size``, ``GET /databases``.

Pinot has no INFORMATION_SCHEMA, so introspection reads the controller.
The connector talks to both with ``httpx.AsyncClient``.

Config::

    {
        "broker_host": "pinot-broker", "broker_port": 8099,
        "controller_host": "pinot-controller", "controller_port": 9000,
        "scheme": "http",              # "http" | "https" (both endpoints)
        "user": "...", "password": "...",   # basic auth (optional)
        "token": "...",                # bearer token instead of basic (optional)
        "database": "default",         # Pinot database (1.2+ multi-db); default schema
        "verify_ssl": true,
        "timeout_seconds": 60,         # Pinot timeoutMs query option
        "use_multistage": false        # run every query on the multi-stage engine
    }

``host`` / ``port`` are accepted as aliases for the broker endpoint and the
controller defaults to the same host on 9000.

Read-only by construction: every user query passes the guard in
:mod:`datalic_pinot.read_guard`; the connector only issues SELECT /
EXPLAIN PLAN FOR on the broker and GETs on the controller.
"""

from __future__ import annotations

import logging
import time
from typing import Any
from urllib.parse import quote as _url_quote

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
from datalic_db_core.read_guard import ReadOnlyQueryError, statement_has_row_limit
from datalic_db_core.security import validate_identifier

from datalic_pinot.authoring import AUTHORING_GUIDANCE
from datalic_pinot.read_guard import enforce_pinot_read_only


logger = logging.getLogger(__name__)

DEFAULT_DATABASE = "default"
QUERY_PATH = "/query/sql"

#: Pinot field data types → SQL-ish names the shared stats mixin and
#: ``normalize_type`` understand. The native Pinot type is kept as
#: ``native_type`` for display.
_PINOT_TO_SQL_TYPE: dict[str, str] = {
    "INT": "integer",
    "LONG": "bigint",
    "FLOAT": "float",
    "DOUBLE": "double",
    "BIG_DECIMAL": "decimal",
    "BOOLEAN": "boolean",
    "TIMESTAMP": "timestamp",
    "STRING": "varchar",
    "JSON": "json",
    "BYTES": "varbinary",
}

# SQL types (from _PINOT_TO_SQL_TYPE) whose MIN / MAX / AVG Pinot computes;
# every other column is profiled without them (Pinot MIN/MAX are numeric-only).
_NUMERIC_SQL_TYPES = frozenset({"integer", "bigint", "float", "double", "decimal"})

# Schema field-spec groups, in the order columns are listed.
_FIELD_SPEC_GROUPS = ("dateTimeFieldSpecs", "dimensionFieldSpecs", "metricFieldSpecs",
                      "complexFieldSpecs")


class PinotQueryError(RuntimeError):
    """Pinot refused or failed a request; carries Pinot's own message."""


def _quote(identifier: str) -> str:
    """Pinot (Calcite) identifier quoting: ``"name"`` with ``"`` doubled."""
    return '"' + str(identifier).replace('"', '""') + '"'


def pinot_sql_type(pinot_type: str) -> str:
    """Map a Pinot field data type (``LONG``) to a SQL type name (``bigint``)."""
    return _PINOT_TO_SQL_TYPE.get(str(pinot_type).upper(), str(pinot_type).lower())


def schema_columns(schema: dict[str, Any]) -> list[dict[str, Any]]:
    """Flatten a Pinot table schema into ``[{name, pinot_type, role, multi}]``.

    Roles: ``datetime`` / ``dimension`` / ``metric`` / ``complex``. A
    dimension with ``singleValueField: false`` is multi-valued (an array).
    """
    out: list[dict[str, Any]] = []
    for group in _FIELD_SPEC_GROUPS:
        role = group.replace("FieldSpecs", "")
        for spec in schema.get(group) or []:
            out.append({
                "name": spec.get("name"),
                "pinot_type": str(spec.get("dataType") or "STRING").upper(),
                "role": "datetime" if role == "dateTime" else role,
                "multi": spec.get("singleValueField", True) is False,
            })
    return out


class PinotConnector(BaseSQLColumnStatsMixin):
    """Read-only Pinot connector (broker SQL + controller metadata)."""

    database_type = "pinot"
    authoring_guidance = AUTHORING_GUIDANCE

    def __init__(
        self, config: dict[str, Any], *, transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self.config = config or {}
        c = self.config
        self._scheme = (c.get("scheme") or "http").lower()
        if self._scheme not in ("http", "https"):
            raise ValueError(f"unknown scheme: {self._scheme!r} (expected 'http' or 'https')")
        self._broker_host = c.get("broker_host") or c.get("host") or "localhost"
        self._broker_port = int(c.get("broker_port") or c.get("port") or 8099)
        self._controller_host = c.get("controller_host") or self._broker_host
        self._controller_port = int(c.get("controller_port") or 9000)
        self._user = c.get("user") or c.get("username")
        self._password = c.get("password")
        self._token = c.get("token")
        self._verify = bool(c.get("verify_ssl", True))
        self._database = c.get("database") or c.get("schema") or DEFAULT_DATABASE
        self._timeout_s = int(c.get("timeout_seconds", 60))
        self._multistage = bool(c.get("use_multistage", False))
        self._transport = transport
        self._broker: httpx.AsyncClient | None = None
        self._controller: httpx.AsyncClient | None = None

    # --- Connection -------------------------------------------------------

    def _client(self, host: str, port: int) -> httpx.AsyncClient:
        headers = {"User-Agent": "datalic-pinot"}
        auth = None
        if self._token:
            headers["Authorization"] = f"Bearer {self._token}"
        elif self._user:
            auth = httpx.BasicAuth(self._user, self._password or "")
        return httpx.AsyncClient(
            base_url=f"{self._scheme}://{host}:{port}", auth=auth, verify=self._verify,
            timeout=httpx.Timeout(self._timeout_s + 10), transport=self._transport,
            headers=headers,
        )

    async def connect(self) -> None:
        """Open broker + controller clients; verify the controller is healthy."""
        if self._broker is not None:
            return
        broker = self._client(self._broker_host, self._broker_port)
        controller = self._client(self._controller_host, self._controller_port)
        try:
            resp = await controller.get("/health")
            resp.raise_for_status()
        except Exception:
            await broker.aclose()
            await controller.aclose()
            raise
        self._broker, self._controller = broker, controller

    async def disconnect(self) -> None:
        """Close both HTTP clients."""
        for c in (self._broker, self._controller):
            if c is not None:
                await c.aclose()
        self._broker = self._controller = None

    async def test_connection(self) -> bool:
        """True when the controller is healthy and the broker runs ``SELECT 1``."""
        try:
            await self.connect()
            _, _, rows = await self._sql("SELECT 1")
            return bool(rows)
        except Exception as e:
            logger.warning("[pinot] test_connection failed: %s", e, exc_info=True)
            return False

    # --- Transport --------------------------------------------------------

    def _db_headers(self, database: str | None) -> dict[str, str]:
        db = database or self._database
        return {} if db == DEFAULT_DATABASE else {"database": db}

    async def _get(self, path: str, database: str | None = None) -> Any:
        """GET a controller path; 404 → ``None``, other errors raise."""
        await self.connect()
        assert self._controller is not None
        resp = await self._controller.get(path, headers=self._db_headers(database))
        if resp.status_code == 404:
            return None
        if resp.status_code >= 400:
            raise PinotQueryError(f"Pinot controller HTTP {resp.status_code}: {resp.text[:300]}")
        return resp.json()

    async def _sql(
        self, query: str, *, multistage: bool | None = None, timeout_seconds: int | None = None,
    ) -> tuple[list[str], list[str], list[list[Any]]]:
        """Run one SQL statement on the broker; return ``(columns, types, rows)``.

        Internal: callers have already guarded user text. Query options are
        set here, by the connector, never taken from the query text.
        """
        await self.connect()
        assert self._broker is not None
        opts = [f"timeoutMs={int(timeout_seconds or self._timeout_s) * 1000}"]
        if self._multistage if multistage is None else multistage:
            opts.append("useMultistageEngine=true")
        body = {"sql": query, "queryOptions": ";".join(opts)}
        resp = await self._broker.post(QUERY_PATH, json=body,
                                       headers=self._db_headers(None))
        if resp.status_code >= 400:
            raise PinotQueryError(f"Pinot broker HTTP {resp.status_code}: {resp.text[:300]}")
        payload = resp.json()
        exceptions = payload.get("exceptions") or []
        if exceptions:
            first = exceptions[0]
            raise PinotQueryError(
                f"Pinot error {first.get('errorCode')}: {str(first.get('message'))[:500]}"
            )
        table = payload.get("resultTable") or {}
        schema = table.get("dataSchema") or {}
        return (
            [str(c) for c in schema.get("columnNames") or []],
            [str(t) for t in schema.get("columnDataTypes") or []],
            table.get("rows") or [],
        )

    async def _dict_rows(self, query: str) -> list[dict[str, Any]]:
        columns, _, rows = await self._sql(query)
        return [dict(zip(columns, r)) for r in rows]

    # --- Introspection ----------------------------------------------------

    async def list_catalogs(self) -> list[str]:
        """Pinot has a single implicit catalog."""
        return ["default"]

    async def list_schemas(self) -> list[str]:
        """Pinot databases (``GET /databases``, Pinot 1.2+); ``["default"]`` before."""
        try:
            dbs = await self._get("/databases")
        except PinotQueryError as e:
            logger.warning("[pinot] /databases unavailable, assuming default only: %s", e)
            dbs = None
        if isinstance(dbs, list) and dbs:
            return sorted(str(d) for d in dbs)
        return [DEFAULT_DATABASE]

    async def list_tables(self, schema: str | None = None) -> list[dict[str, str]]:
        """Logical tables in a Pinot database (OFFLINE/REALTIME pairs merged).

        Return-item shape:
            {"name": "<bare>", "schema": "<database>", "table_type": "TABLE",
             "fully_qualified": '"<bare>"'}   (or '"<db>"."<bare>"' off default)
        """
        db = schema or self._database
        data = await self._get("/tables", database=db) or {}
        names: list[str] = []
        for raw in data.get("tables") or []:
            name = str(raw)
            if db != DEFAULT_DATABASE and name.startswith(f"{db}."):
                name = name[len(db) + 1:]
            names.append(name)
        return [
            {
                "name": n, "schema": db, "table_type": "TABLE",
                "fully_qualified": _quote(n) if db == DEFAULT_DATABASE
                else f"{_quote(db)}.{_quote(n)}",
            }
            for n in sorted(set(names))
        ]

    async def list_views(self, schema: str | None = None) -> list[dict[str, str]]:
        """Pinot has no views."""
        return []

    async def _table_schema(self, table: str, schema: str | None) -> dict[str, Any]:
        validate_identifier(table, "table name")
        data = await self._get(f"/tables/{_url_quote(table, safe='')}/schema", database=schema)
        if not data:
            raise ValueError(f"table not found: {table}")
        return data

    async def describe_table(self, table: str, schema: str | None = None) -> SchemaResponse:
        """Columns from the controller's table schema; row count via COUNT(*)."""
        spec = await self._table_schema(table, schema)
        columns = []
        for f in schema_columns(spec):
            sql_type = pinot_sql_type(f["pinot_type"])
            native = f["pinot_type"] + ("[]" if f["multi"] else "")
            columns.append(ColumnInfo(
                name=str(f["name"]),
                data_type="array" if f["multi"] else normalize_type(sql_type),
                native_type=native,
                description=f"{f['role']} column",
            ))
        stats = await self.get_table_stats(table, schema=schema)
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
        """Run one read-only Pinot SQL statement.

        Pinot silently caps a selection without LIMIT at 10 rows, so a
        statement with no top-level LIMIT gets ``LIMIT max_rows + 1``
        appended (the extra row detects truncation). Grid sort/paging is
        appended the same way when the statement has no ORDER BY / LIMIT
        of its own (``ORDER BY "c" DIR LIMIT offset, n`` — Pinot's paging
        form); otherwise the statement is wrapped as a subquery and run on
        the multi-stage engine, the only one that accepts subqueries.
        """
        if not isinstance(query, str):
            raise ValueError("Pinot requires a SQL query string")
        stmt = self._guard(query)
        direction = (order_dir or "asc").lower()
        if direction not in ("asc", "desc"):
            raise ValueError(f"unknown sort direction: {order_dir!r} (expected 'asc' or 'desc')")

        base = query.strip().rstrip(";").rstrip()
        has_limit = statement_has_row_limit(stmt.root)
        has_order = bool(getattr(stmt.root, "args", {}).get("order"))
        cap = int(max_rows) + 1 if max_rows else None
        multistage: bool | None = None
        run_query = base
        if order_by or offset:
            order = ""
            if order_by:
                validate_identifier(order_by, "order_by column")
                order = f" ORDER BY {_quote(order_by)} {direction.upper()}"
            n = cap or 1_000_000
            if not has_limit and not has_order:
                run_query = f"{base}{order} LIMIT {int(offset)}, {n}"
            else:
                run_query = f"SELECT * FROM ({base}){order} LIMIT {n} OFFSET {int(offset)}"
                multistage = True
        elif cap and not has_limit:
            run_query = f"{base} LIMIT {cap}"

        start = time.perf_counter()
        columns, _, raw = await self._sql(run_query, multistage=multistage,
                                          timeout_seconds=timeout_seconds)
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
        """``EXPLAIN PLAN FOR`` the guarded query. Pinot has no EXPLAIN ANALYZE."""
        if not isinstance(query, str):
            raise ValueError("Pinot requires a SQL query string for EXPLAIN")
        if analyze:
            raise ValueError("Pinot has no EXPLAIN ANALYZE; use analyze=False")
        self._guard(query)
        columns, _, rows = await self._sql(f"EXPLAIN PLAN FOR {query.strip().rstrip(';')}")
        lines = [" | ".join(str(v) for v in r) for r in rows]
        plan_rows = [dict(zip(columns, r)) for r in rows]
        return ExplainResult(plan_text="\n".join(lines),
                             plan_json={"columns": columns, "rows": plan_rows})

    # --- Metadata / stats -------------------------------------------------

    async def get_version(self) -> str:
        """Controller version from ``GET /version`` (best effort)."""
        try:
            data = await self._get("/version")
        except Exception as e:  # noqa: BLE001 — version is cosmetic
            logger.warning("[pinot] /version unavailable: %s", e)
            data = None
        if isinstance(data, dict) and data:
            v = data.get("pinot-controller") or data.get("pinot") or next(iter(data.values()))
            return f"Apache Pinot {v}"
        return "Apache Pinot (unknown version)"

    async def get_database_stats(self) -> DatabaseStats:
        """Table count in the configured database plus the version."""
        tables = await self.list_tables(self._database)
        return DatabaseStats(
            database_name=self._database, database_type=self.database_type,
            version=await self.get_version(), table_count=len(tables),
            extra={"database": self._database},
        )

    async def get_table_stats(self, table: str, schema: str | None = None) -> TableStats:
        """Size from ``GET /tables/{t}/size``; exact row count via ``COUNT(*)``."""
        validate_identifier(table, "table name")
        size = None
        segments = None
        try:
            data = await self._get(f"/tables/{_url_quote(table, safe='')}/size", database=schema)
            if isinstance(data, dict):
                raw = data.get("reportedSizeInBytes")
                size = int(raw) if raw is not None and int(raw) >= 0 else None
                off = (data.get("offlineSegments") or {}).get("segments") or {}
                rt = (data.get("realtimeSegments") or {}).get("segments") or {}
                segments = len(off) + len(rt)
        except PinotQueryError as e:
            logger.warning("[pinot] size unavailable for %s: %s", table, e)
        row_count = None
        try:
            row_count = await self.count_rows(table, schema)
        except PinotQueryError as e:
            logger.warning("[pinot] row count unavailable for %s: %s", table, e)
        return TableStats(
            name=table, row_count=row_count, total_size_bytes=size,
            total_size=_format_bytes(size) if size is not None else None,
            extra={"segment_count": segments} if segments is not None else None,
        )

    def _fqn(self, table: str, schema: str | None = None) -> str:
        validate_identifier(table, "table name")
        db = schema or self._database
        validate_identifier(db, "database name")
        return _quote(table) if db == DEFAULT_DATABASE else f"{_quote(db)}.{_quote(table)}"

    async def sample(self, table: str, limit: int = 5) -> QueryResponse:
        """First ``limit`` rows."""
        return await self.execute(f"SELECT * FROM {self._fqn(table)} LIMIT {int(limit)}",
                                  max_rows=limit)

    async def read_rows(
        self, table: str, limit: int, offset: int = 0,
        order_by: str | None = None, order_dir: str = "asc",
    ) -> QueryResponse:
        """Preview read with Pinot's ``LIMIT offset, n`` paging (SupportsRowRead)."""
        direction = (order_dir or "asc").lower()
        if direction not in ("asc", "desc"):
            raise ValueError(f"unknown sort direction: {order_dir!r} (expected 'asc' or 'desc')")
        order = ""
        if order_by:
            validate_identifier(order_by, "order_by column")
            order = f" ORDER BY {_quote(order_by)} {direction.upper()}"
        q = f"SELECT * FROM {self._fqn(table)}{order} LIMIT {int(offset)}, {int(limit)}"
        return await self.execute(q, max_rows=limit)

    async def count_rows(self, table: str, schema: str | None = None) -> int:
        """Exact ``COUNT(*)`` (SupportsRowCount)."""
        rows = await self._dict_rows(f"SELECT COUNT(*) AS c FROM {self._fqn(table, schema)}")
        return int(rows[0]["c"]) if rows else 0

    async def count_query(self, query: str | dict | list) -> int:
        """Exact row count of a read query's result (SupportsQueryCount).

        Needs a subquery, so it runs on the multi-stage engine.
        """
        if not isinstance(query, str):
            raise ValueError("Pinot requires a SQL query string")
        self._guard(query)
        inner = query.rstrip("; \n\t")
        columns, _, rows = await self._sql(
            f"SELECT COUNT(*) AS c FROM ({inner}) AS _c", multistage=True,
        )
        return int(rows[0][0]) if rows else 0

    # --- BaseSQLColumnStatsMixin plumbing (analyze_column / column stats) ---

    async def _execute_stats_query(
        self, query: str, params: list | None = None,
    ) -> list[dict[str, Any]]:
        if params:
            raise ValueError("Pinot SQL has no bind parameters; stats queries must be literal")
        # The mixin always qualifies as "<schema>"."<table>"; the default
        # Pinot database is addressed by the bare table name.
        return await self._dict_rows(query.replace(f"{_quote(DEFAULT_DATABASE)}.", ""))

    def _get_schema(self) -> str:
        return self._database

    def _quote(self, identifier: str) -> str:  # type: ignore[override]
        return _quote(identifier)

    async def _get_columns(self, table: str, schema: str) -> list[dict[str, str]]:
        spec = await self._table_schema(table, schema)
        return [
            {"column_name": str(f["name"]),
             "data_type": "array" if f["multi"] else pinot_sql_type(f["pinot_type"])}
            for f in schema_columns(spec)
        ]

    async def analyze_column(
        self,
        table: str,
        column: str,
        where_clause: str | None = None,
        top_n: int = 10,
        schema: str | None = None,
    ) -> dict[str, Any]:
        """Single-column profile (shared SQL mixin, Pinot spelling).

        ``schema`` is the Pinot database (default: the configured one). A
        ``where_clause`` is spliced into the stats SQL, so it is run through
        the Pinot guard first.
        """
        if where_clause:
            # The predicate is spliced into the stats SQL; it must not smuggle
            # SET / OPTION / groovy past the guard.
            self._guard(f"SELECT 1 FROM t WHERE ({where_clause})")
        db = schema or self._database
        validate_identifier(column, "column name")
        if top_n < 1 or top_n > 100:
            raise ValueError(f"top_n must be in [1, 100]; got {top_n}")
        col_type = next(
            (c["data_type"] for c in await self._get_columns(table, db)
             if c["column_name"] == column),
            None,
        )
        if col_type in _NUMERIC_SQL_TYPES:
            return await super().analyze_column(
                table=table, column=column, where_clause=where_clause, top_n=top_n,
                schema=db,
            )
        return await self._analyze_non_numeric(table, column, where_clause, top_n, db, col_type)

    async def _analyze_non_numeric(
        self, table: str, column: str, where_clause: str | None, top_n: int,
        db: str, col_type: str | None,
    ) -> dict[str, Any]:
        """Profile a string / boolean / timestamp / multi-value column.

        Pinot's MIN / MAX are numeric-only — on a STRING column the broker
        fails with ``NumberFormatException`` (seen live on the QuickStart's
        ``baseballStats.league``), so the shared mixin's core query cannot be
        used. This path counts rows, non-nulls and distinct values, then the
        top-N values, and leaves min/max/mean/stddev empty.
        """
        qt = self._fqn(table, db)
        qc = _quote(column)
        where_sql = f" WHERE ({where_clause})" if where_clause else ""
        core = (await self._dict_rows(
            f"SELECT COUNT(*) AS row_count, COUNT({qc}) AS non_null_count, "
            f"DISTINCTCOUNT({qc}) AS distinct_count FROM {qt}{where_sql}"
        ) or [{}])[0]
        row_count = int(core.get("row_count") or 0)
        non_null = int(core.get("non_null_count") or 0)
        distinct = int(core.get("distinct_count") or 0)
        envelope: dict[str, Any] = {
            "row_count": row_count,
            "non_null_count": non_null,
            "null_count": max(row_count - non_null, 0),
            "null_rate": (max(row_count - non_null, 0) / row_count) if row_count else 0.0,
            "distinct_count": distinct,
            "cardinality_ratio": (distinct / row_count) if row_count else 0.0,
            "min": None, "max": None, "mean": None, "stddev": None,
            "top_values": None,
            "top_values_skipped_reason": None,
            "inferred_type": (
                "datetime" if col_type == "timestamp"
                else "unknown" if col_type is None else "string"
            ),
            "schema_type": col_type,
        }
        threshold = top_n * 10
        if distinct == 0:
            envelope["top_values_skipped_reason"] = "column has zero distinct values"
        elif distinct > threshold:
            envelope["top_values_skipped_reason"] = (
                f"high cardinality ({distinct:,} distinct > threshold {threshold:,}); "
                f"top-N not informative — filter with where_clause and re-run"
            )
        else:
            try:
                rows = await self._dict_rows(
                    f"SELECT {qc} AS \"value\", COUNT(*) AS cnt FROM {qt}{where_sql} "
                    f"GROUP BY {qc} ORDER BY cnt DESC LIMIT {int(top_n)}"
                )
                envelope["top_values"] = [
                    {"value": r.get("value"), "count": int(r.get("cnt") or 0)} for r in rows
                ]
            except PinotQueryError as e:
                logger.warning("[pinot] top-N failed for %s.%s.%s: %s", db, table, column, e,
                               exc_info=True)
                envelope["top_values_skipped_reason"] = f"top-N query failed: {e}"
        return envelope

    def _avg_expression(self, col: str) -> str:
        return f"AVG({col})"

    def _stddev_expression(self, col: str) -> str:
        # STDDEV_SAMP is a built-in Pinot aggregation (no extension needed).
        return f"STDDEV_SAMP({col})"

    def _cast_to_varchar(self, expr: str) -> str:
        return f"CAST({expr} AS STRING)"

    # --- Chart-axis classification / read-only --------------------------

    def classify_result_columns(self, columns: list, rows: list):
        """Delegate to the SQL-family default."""
        return classify_result_columns_sql(columns, rows)

    def _guard(self, query: str):
        """Run the Pinot guard; raise the canonical read-only error on refusal."""
        from datalic_db_core.read_only import READ_ONLY_ERROR_MSG, ReadOnlyViolationError

        try:
            return enforce_pinot_read_only(query)
        except ReadOnlyQueryError as e:
            raise ReadOnlyViolationError(READ_ONLY_ERROR_MSG) from e

    def enforce_read_only(self, query: str) -> None:
        """Refuse anything but one read-only Pinot statement (canonical error)."""
        self._guard(query)

    async def introspect_scope(self) -> dict:
        """Scope for access control: the Pinot databases."""
        databases: list[dict[str, Any]] = []
        try:
            for s in await self.list_schemas():
                databases.append({"name": s, "schema_count": 0, "table_count": 0})
        except Exception as e:
            logger.warning("pinot introspect_scope failed: %s", e, exc_info=True)
        return {"databases": databases, "objects": []}


def _format_bytes(n: int) -> str:
    size = float(n)
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if size < 1024:
            return f"{size:.1f} {unit}"
        size /= 1024
    return f"{size:.1f} PB"


__all__ = ["PinotConnector", "PinotQueryError", "pinot_sql_type", "schema_columns"]
