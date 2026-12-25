"""Dremio connector — Dremio SQL over Arrow Flight, read-only.

Results travel over Arrow Flight (``pyarrow.flight``, port 32010): Dremio
plans the SQL, then streams columnar record batches back — no JSON
encoding, no REST job polling. The connector stops reading batches once
it has ``max_rows + 1`` rows, so a large result never crosses the wire in
full.

Config::

    {
        "host": "dremio.example.com",
        "port": 32010,                 # Arrow Flight port
        "tls": false,                  # grpc+tls when true
        "verify_ssl": true,            # false disables server cert checks (tls only)
        "user": "datalic_reader",      # basic auth (user + password) ...
        "password": "...",
        "token": "...",                # ... or a personal access token (PAT)
        "schema": "space.folder",      # optional default path for unqualified names
        "timeout_seconds": 120,
        "routing_queue": "...",        # optional workload-management queue
    }

Dataset paths: Dremio addresses a dataset as
``<source-or-space>.<folder>...<dataset>``. ``INFORMATION_SCHEMA`` reports
the parent path as one dot-joined ``TABLE_SCHEMA`` string (``space.folder``);
every method that takes ``schema`` accepts that dotted string and quotes
each segment separately (``"space"."folder"."dataset"``).

Read-only by construction: every user query passes the AST guard in
:mod:`datalic_dremio.read_guard`; the connector itself only sends SELECT /
EXPLAIN PLAN FOR / INFORMATION_SCHEMA / sys reads; and the README tells
operators to give the Datalic user SELECT-only privileges.
"""

from __future__ import annotations

import asyncio
import logging
import time
from dataclasses import dataclass, field
from typing import Any, Protocol

from datalic_db_core import (
    BaseSQLColumnStatsMixin,
    ColumnInfo,
    ColumnStats,
    DatabaseStats,
    ExplainResult,
    QueryResponse,
    SchemaResponse,
    TableStats,
    classify_result_columns_sql,
    normalize_type,
)
from datalic_db_core.security import validate_identifier

from datalic_dremio.authoring import AUTHORING_GUIDANCE
from datalic_dremio.read_guard import raise_if_not_read_only


logger = logging.getLogger(__name__)

# Numeric / temporal native type names as INFORMATION_SCHEMA reports them.
_NUMERIC = {"integer", "int", "bigint", "smallint", "tinyint", "double", "float",
            "real", "decimal", "numeric"}
_TEMPORAL = {"date", "time", "timestamp"}
_BOOLEAN = {"boolean"}
_SYSTEM_ROOTS = {"INFORMATION_SCHEMA", "sys", "$scratch"}


class DremioQueryError(RuntimeError):
    """Dremio refused or failed a SQL request; carries Dremio's own message."""


@dataclass
class QueryResult:
    """One query's answer: column names, Arrow type names, row tuples."""

    columns: list[str]
    types: list[str]
    rows: list[tuple]
    truncated: bool = False
    extra: dict[str, Any] = field(default_factory=dict)


class Transport(Protocol):
    """What the connector needs from a wire transport (Flight or a fake)."""

    def open(self) -> None: ...

    def close(self) -> None: ...

    def query(self, sql: str, max_rows: int | None) -> QueryResult: ...


class FlightTransport:
    """Arrow Flight client for Dremio (blocking; the connector runs it in a thread).

    Auth: basic (``authenticate_basic_token`` → bearer header) or a personal
    access token sent as ``authorization: Bearer <pat>``.
    """

    def __init__(self, config: dict[str, Any]) -> None:
        self._host = config.get("host", "localhost")
        self._port = int(config.get("port", 32010))
        self._tls = bool(config.get("tls", False))
        self._verify = bool(config.get("verify_ssl", True))
        self._user = config.get("user") or config.get("username")
        self._password = config.get("password") or ""
        self._token = config.get("token")
        self._timeout = float(config.get("timeout_seconds", 120))
        self._schema = config.get("schema")
        self._queue = config.get("routing_queue")
        self._client: Any = None
        self._headers: list[tuple[bytes, bytes]] = []

    def open(self) -> None:
        """Connect and authenticate; raises on bad credentials."""
        from pyarrow import flight

        scheme = "grpc+tls" if self._tls else "grpc+tcp"
        kwargs: dict[str, Any] = {}
        if self._tls and not self._verify:
            kwargs["disable_server_verification"] = True
        client = flight.FlightClient(f"{scheme}://{self._host}:{self._port}", **kwargs)
        headers: list[tuple[bytes, bytes]] = []
        if self._token:
            headers.append((b"authorization", f"Bearer {self._token}".encode()))
        elif self._user:
            headers.append(client.authenticate_basic_token(self._user, self._password))
        else:
            client.close()
            raise ValueError("Dremio needs either user + password or a personal access token")
        # Session properties Dremio's Flight endpoint reads from headers.
        if self._schema:
            headers.append((b"schema", str(self._schema).encode()))
        if self._queue:
            headers.append((b"routing_queue", str(self._queue).encode()))
        self._client = client
        self._headers = headers

    def close(self) -> None:
        """Close the Flight client."""
        if self._client is not None:
            self._client.close()
            self._client = None

    def query(self, sql: str, max_rows: int | None) -> QueryResult:
        """Plan ``sql`` and stream batches until ``max_rows + 1`` rows are held."""
        from pyarrow import flight

        if self._client is None:
            self.open()
        options = flight.FlightCallOptions(headers=self._headers, timeout=self._timeout)
        try:
            info = self._client.get_flight_info(flight.FlightDescriptor.for_command(sql), options)
            columns = list(info.schema.names)
            types = [str(f.type) for f in info.schema]
            rows: list[tuple] = []
            cap = None if not max_rows else int(max_rows) + 1
            for endpoint in info.endpoints:
                reader = self._client.do_get(endpoint.ticket, options)
                while cap is None or len(rows) < cap:
                    try:
                        chunk = reader.read_chunk()
                    except StopIteration:
                        break
                    batch = chunk.data
                    if batch is None:
                        continue
                    cols = [batch.column(i).to_pylist() for i in range(batch.num_columns)]
                    rows.extend(zip(*cols) if cols else [() for _ in range(batch.num_rows)])
                if cap is not None and len(rows) >= cap:
                    break
        except flight.FlightError as e:
            raise DremioQueryError(f"Dremio: {_first_line(str(e))}") from e
        truncated = cap is not None and len(rows) > int(max_rows)
        return QueryResult(columns=columns, types=types,
                           rows=rows[: int(max_rows)] if truncated else rows,
                           truncated=truncated)


def quote_part(identifier: str) -> str:
    """Dremio identifier quoting: ``"name"`` with ``"`` doubled."""
    return '"' + str(identifier).replace('"', '""') + '"'


def split_path(path: str | list[str] | tuple[str, ...]) -> list[str]:
    """A dataset parent path → its segments (``"space.folder"`` → 2 parts)."""
    parts = list(path) if isinstance(path, (list, tuple)) else str(path).split(".")
    parts = [p for p in (s.strip() for s in parts) if p]
    if not parts:
        raise ValueError("empty Dremio path")
    for p in parts:
        validate_identifier(p, "path segment")
    return parts


def quote_path(path: str | list[str] | tuple[str, ...]) -> str:
    """``"space.folder"`` → ``"space"."folder"`` (each segment quoted)."""
    return ".".join(quote_part(p) for p in split_path(path))


def _literal(value: str) -> str:
    """Single-quoted SQL string literal (Flight has no bind parameters)."""
    return "'" + str(value).replace("'", "''") + "'"


def _first_line(text: str) -> str:
    return (text or "").strip().splitlines()[0][:400] if text else ""


class DremioConnector(BaseSQLColumnStatsMixin):
    """Read-only Dremio connector (sources, spaces, folders, views)."""

    database_type = "dremio"
    authoring_guidance = AUTHORING_GUIDANCE

    def __init__(self, config: dict[str, Any], *, transport: Transport | None = None) -> None:
        self.config = config or {}
        self._schema: str | None = self.config.get("schema") or None
        self._transport: Transport = transport or FlightTransport(self.config)
        self._connected = False

    # --- Connection -------------------------------------------------------

    async def connect(self) -> None:
        """Open the Flight connection and authenticate."""
        if self._connected:
            return
        await asyncio.to_thread(self._transport.open)
        self._connected = True

    async def disconnect(self) -> None:
        """Close the Flight connection."""
        if self._connected:
            await asyncio.to_thread(self._transport.close)
            self._connected = False

    async def test_connection(self) -> bool:
        """True when Dremio authenticates and ``SELECT 1`` runs."""
        try:
            res = await self._run("SELECT 1")
            return bool(res.rows)
        except Exception as e:
            logger.warning("[dremio] test_connection failed: %s", e, exc_info=True)
            return False

    async def _run(self, sql: str, max_rows: int | None = None) -> QueryResult:
        """Internal: run already-trusted SQL. Callers guard user text first."""
        await self.connect()
        return await asyncio.to_thread(self._transport.query, sql, max_rows)

    async def _dict_rows(self, sql: str) -> list[dict[str, Any]]:
        res = await self._run(sql)
        return [dict(zip(res.columns, r)) for r in res.rows]

    def _default_path(self, schema: str | None) -> str:
        s = schema or self._schema
        if not s:
            raise ValueError("schema is required: Dremio has no default path for this "
                             "connection (set config['schema'] or pass schema=)")
        return s

    def _fqn(self, table: str, schema: str | None = None) -> str:
        validate_identifier(table, "table name")
        return f"{quote_path(self._default_path(schema))}.{quote_part(table)}"

    # --- Introspection ----------------------------------------------------

    async def list_catalogs(self) -> list[str]:
        """Top-level containers: sources, spaces and home spaces (first path segment)."""
        schemas = await self.list_schemas()
        return sorted({s.split(".", 1)[0] for s in schemas} - _SYSTEM_ROOTS)

    async def list_schemas(self) -> list[str]:
        """Every container path (``source``, ``space.folder``, ...) as Dremio reports it."""
        rows = await self._dict_rows(
            'SELECT SCHEMA_NAME AS s FROM INFORMATION_SCHEMA."SCHEMATA" ORDER BY SCHEMA_NAME'
        )
        return [str(r["s"]) for r in rows]

    async def _list_relations(self, schema: str | None, view_only: bool) -> list[dict[str, str]]:
        s = self._default_path(schema)
        split_path(s)  # validates every segment before it is spliced as a literal
        where = f"TABLE_SCHEMA = {_literal(s)}"
        if view_only:
            where += " AND TABLE_TYPE = 'VIEW'"
        else:
            where += " AND TABLE_TYPE <> 'SYSTEM_TABLE'"
        rows = await self._dict_rows(
            'SELECT TABLE_NAME AS n, TABLE_TYPE AS t FROM INFORMATION_SCHEMA."TABLES" '
            f"WHERE {where} ORDER BY TABLE_NAME"
        )
        return [
            {
                "name": str(r["n"]),
                "schema": s,
                "table_type": "VIEW" if str(r["t"]).upper() == "VIEW" else "TABLE",
                "fully_qualified": f"{quote_path(s)}.{quote_part(str(r['n']))}",
            }
            for r in rows
        ]

    async def list_tables(self, schema: str | None = None) -> list[dict[str, str]]:
        """Tables and views directly under ``schema`` (a dotted path).

        Return-item shape:
            {"name": "<bare>", "schema": "<a.b>", "table_type": "TABLE"|"VIEW",
             "fully_qualified": '"<a>"."<b>"."<bare>"'}
        """
        return await self._list_relations(schema, view_only=False)

    async def list_views(self, schema: str | None = None) -> list[dict[str, str]]:
        """Views (virtual datasets) directly under ``schema``."""
        return await self._list_relations(schema, view_only=True)

    async def _columns(self, table: str, schema: str) -> list[dict[str, Any]]:
        validate_identifier(table, "table name")
        split_path(schema)
        return await self._dict_rows(
            "SELECT COLUMN_NAME AS column_name, DATA_TYPE AS data_type, "
            'IS_NULLABLE AS nl FROM INFORMATION_SCHEMA."COLUMNS" '
            f"WHERE TABLE_SCHEMA = {_literal(schema)} AND TABLE_NAME = {_literal(table)} "
            "ORDER BY ORDINAL_POSITION"
        )

    async def describe_table(self, table: str, schema: str | None = None) -> SchemaResponse:
        """Columns from INFORMATION_SCHEMA; table type from INFORMATION_SCHEMA.TABLES."""
        s = self._default_path(schema)
        rows = await self._columns(table, s)
        if not rows:
            raise ValueError(f"table not found: {s}.{table}")
        kind = await self._dict_rows(
            'SELECT TABLE_TYPE AS t FROM INFORMATION_SCHEMA."TABLES" '
            f"WHERE TABLE_SCHEMA = {_literal(s)} AND TABLE_NAME = {_literal(table)}"
        )
        columns = [
            ColumnInfo(
                name=str(r["column_name"]),
                data_type=normalize_type(str(r["data_type"])),
                native_type=str(r["data_type"]),
                nullable=str(r.get("nl", "YES")).upper() == "YES",
            )
            for r in rows
        ]
        table_type = "VIEW" if kind and str(kind[0]["t"]).upper() == "VIEW" else "TABLE"
        return SchemaResponse(name=table, database_type=self.database_type,
                              columns=columns, row_count=None, table_type=table_type)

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
        """Run one read-only Dremio SQL statement.

        Batches stop streaming once ``max_rows + 1`` rows are held, so
        truncation is detectable without fetching the whole result. Grid
        sort/paging wraps the query: Dremio spells the tail
        ``ORDER BY ... LIMIT n OFFSET m``.
        """
        if not isinstance(query, str):
            raise ValueError("Dremio requires a SQL query string")
        self.enforce_read_only(query)
        direction = (order_dir or "asc").lower()
        if direction not in ("asc", "desc"):
            raise ValueError(f"unknown sort direction: {order_dir!r} (expected 'asc' or 'desc')")
        run_query = query.rstrip().rstrip(";")
        if order_by or offset:
            tail = ""
            if order_by:
                validate_identifier(order_by, "order_by column")
                tail += f" ORDER BY {quote_part(order_by)} {direction.upper()}"
            if max_rows:
                tail += f" LIMIT {int(max_rows) + 1}"
            if offset:
                tail += f" OFFSET {int(offset)}"
            run_query = f"SELECT * FROM ({run_query}) AS _q{tail}"
        start = time.perf_counter()
        res = await self._run(run_query, max_rows=max_rows or None)
        elapsed = int((time.perf_counter() - start) * 1000)
        rows = [dict(zip(res.columns, r)) for r in res.rows]
        return QueryResponse(
            columns=res.columns, rows=rows, row_count=len(rows), execution_time_ms=elapsed,
            database_type=self.database_type, query=query, truncated=res.truncated,
        )

    async def explain(self, query: str | dict | list, analyze: bool = False) -> ExplainResult:
        """``EXPLAIN PLAN FOR`` the guarded query (Dremio has no EXPLAIN ANALYZE)."""
        if not isinstance(query, str):
            raise ValueError("Dremio requires a SQL query string for EXPLAIN")
        if analyze:
            raise ValueError("Dremio has no EXPLAIN ANALYZE; use analyze=False")
        self.enforce_read_only(query)
        res = await self._run(f"EXPLAIN PLAN FOR {query.rstrip().rstrip(';')}")
        text = "\n".join(str(r[-1]) for r in res.rows) if res.rows else ""
        return ExplainResult(plan_text=text)

    # --- Metadata / stats -------------------------------------------------

    async def get_version(self) -> str:
        """Server version from ``sys.version``."""
        try:
            rows = await self._dict_rows("SELECT version FROM sys.version")
            if rows and rows[0].get("version"):
                return f"Dremio {rows[0]['version']}"
        except DremioQueryError as e:
            logger.warning("[dremio] sys.version unavailable: %s", e)
        return "Dremio (unknown version)"

    async def get_database_stats(self) -> DatabaseStats:
        """Dataset count from INFORMATION_SCHEMA plus catalog list."""
        version = await self.get_version()
        rows = await self._dict_rows(
            'SELECT COUNT(*) AS c FROM INFORMATION_SCHEMA."TABLES" '
            "WHERE TABLE_TYPE <> 'SYSTEM_TABLE'"
        )
        catalogs = await self.list_catalogs()
        return DatabaseStats(
            database_name=self._schema or "dremio", database_type=self.database_type,
            version=version, table_count=int(rows[0]["c"]) if rows else 0,
            extra={"catalogs": catalogs},
        )

    async def get_table_stats(self, table: str, schema: str | None = None) -> TableStats:
        """Exact row count (Dremio exposes no cheap per-dataset statistics)."""
        return TableStats(name=table, row_count=await self.count_rows(table, schema))

    async def sample(self, table: str, limit: int = 5) -> QueryResponse:
        """First ``limit`` rows of a dataset under the default path."""
        return await self.execute(f"SELECT * FROM {self._fqn(table)} LIMIT {int(limit)}",
                                  max_rows=limit)

    async def read_rows(
        self, table: str, limit: int, offset: int = 0,
        order_by: str | None = None, order_dir: str = "asc",
        schema: str | None = None,
    ) -> QueryResponse:
        """Deterministic preview read (SupportsRowRead), ``LIMIT n OFFSET m``."""
        direction = (order_dir or "asc").lower()
        if direction not in ("asc", "desc"):
            raise ValueError(f"unknown sort direction: {order_dir!r} (expected 'asc' or 'desc')")
        order = ""
        if order_by:
            validate_identifier(order_by, "order_by column")
            order = f" ORDER BY {quote_part(order_by)} {direction.upper()}"
        q = f"SELECT * FROM {self._fqn(table, schema)}{order} LIMIT {int(limit)}"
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
            raise ValueError("Dremio requires a SQL query string")
        self.enforce_read_only(query)
        inner = query.rstrip("; \n\t")
        rows = await self._dict_rows(f"SELECT COUNT(*) AS c FROM ({inner}) AS _c")
        return int(rows[0]["c"]) if rows else 0

    # --- Column profiling -------------------------------------------------
    #
    # The shared mixin composes ``"<schema>"."<table>"``, which cannot name a
    # dataset several folders deep (``"space"."folder"."t"``). Dremio
    # therefore implements both profiling entry points natively, keeping the
    # mixin's envelope shape and its small override hooks.

    async def _execute_stats_query(self, query: str, params: list | None = None) -> list[dict]:
        return await self._dict_rows(query)

    def _get_schema(self) -> str:
        return self._default_path(None)

    def _quote(self, identifier: str) -> str:  # type: ignore[override]
        return quote_part(identifier)

    async def _get_columns(self, table: str, schema: str) -> list[dict[str, str]]:
        return [{"column_name": r["column_name"], "data_type": r["data_type"]}
                for r in await self._columns(table, schema)]

    def _avg_expression(self, col: str) -> str:
        return f"AVG(CAST({col} AS DOUBLE))"

    async def analyze_column(
        self,
        table: str,
        column: str,
        where_clause: str | None = None,
        top_n: int = 10,
        schema: str | None = None,
    ) -> dict[str, Any]:
        """Single-column profile envelope (same keys as the SQL-family mixin).

        ``schema`` is a dotted Dremio path; each segment is quoted. The
        caller's ``where_clause`` is guarded as part of a full read query
        before it runs.
        """
        validate_identifier(column, "column name")
        if top_n < 1 or top_n > 100:
            raise ValueError(f"top_n must be in [1, 100]; got {top_n}")
        s = self._default_path(schema)
        qt = self._fqn(table, s)
        qc = quote_part(column)
        where_sql = f" WHERE ({where_clause})" if where_clause else ""

        col_type = None
        for r in await self._get_columns(table, s):
            if r["column_name"] == column:
                col_type = str(r["data_type"]).strip().lower()
                break
        base = col_type.split("(")[0].strip() if col_type else None
        is_numeric = base in _NUMERIC
        is_date = base in _TEMPORAL
        is_bool = base in _BOOLEAN

        exprs = ["COUNT(*) AS row_count", f"COUNT({qc}) AS non_null_count",
                 f"COUNT(DISTINCT {qc}) AS distinct_count"]
        if not is_bool:
            exprs += [f"MIN({qc}) AS min_val", f"MAX({qc}) AS max_val"]
        if is_numeric:
            exprs += [f"{self._avg_expression(qc)} AS avg_val",
                      f"STDDEV_SAMP({qc}) AS stddev_val"]
        core_sql = f"SELECT {', '.join(exprs)} FROM {qt}{where_sql}"
        if where_clause:
            self.enforce_read_only(core_sql)
        core_rows = await self._dict_rows(core_sql)
        core = core_rows[0] if core_rows else {}

        row_count = int(core.get("row_count") or 0)
        non_null = int(core.get("non_null_count") or 0)
        distinct = int(core.get("distinct_count") or 0)
        null_count = max(row_count - non_null, 0)

        def _f(v: Any) -> Any:
            try:
                return float(v) if v is not None else None
            except (TypeError, ValueError):
                return v

        envelope: dict[str, Any] = {
            "row_count": row_count,
            "non_null_count": non_null,
            "null_count": null_count,
            "null_rate": (null_count / row_count) if row_count else 0.0,
            "distinct_count": distinct,
            "cardinality_ratio": (distinct / row_count) if row_count else 0.0,
            "min": core.get("min_val"),
            "max": core.get("max_val"),
            "mean": _f(core.get("avg_val")) if is_numeric else None,
            "stddev": _f(core.get("stddev_val")) if is_numeric else None,
            "top_values": None,
            "top_values_skipped_reason": None,
            "inferred_type": ("numeric" if is_numeric else "datetime" if is_date
                              else "string" if col_type else "unknown"),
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
            top_sql = (f"SELECT CAST({qc} AS VARCHAR) AS \"value\", COUNT(*) AS cnt "
                       f"FROM {qt}{where_sql} GROUP BY {qc} ORDER BY cnt DESC LIMIT {top_n}")
            try:
                envelope["top_values"] = [
                    {"value": r.get("value"), "count": int(r.get("cnt") or 0)}
                    for r in await self._dict_rows(top_sql)
                ]
            except DremioQueryError as e:
                logger.warning("[analyze_column] dremio top-N failed for %s.%s.%s: %s",
                               s, table, column, e, exc_info=True)
                envelope["top_values_skipped_reason"] = f"top-N query failed: {e}"
        return envelope

    async def get_column_stats(
        self, table: str, schema: str | None = None,
    ) -> dict[str, ColumnStats]:
        """Per-column stats, one :meth:`analyze_column` call per column."""
        s = self._default_path(schema)
        result: dict[str, ColumnStats] = {}
        for col in await self._get_columns(table, s):
            name = str(col["column_name"])
            try:
                env = await self.analyze_column(table, name, top_n=20, schema=s)
            except DremioQueryError as e:
                logger.warning("[dremio] column stats failed for %s.%s.%s: %s",
                               s, table, name, e)
                continue
            total = env["row_count"]
            st = ColumnStats(
                total_count=total, distinct_count=env["distinct_count"],
                null_count=env["null_count"], null_percentage=env["null_rate"],
                min_value=env["min"], max_value=env["max"], avg_value=env["mean"],
            )
            st.is_unique = st.distinct_count >= (total - st.null_count) * 0.99 if total else False
            st.is_categorical = 0 < st.distinct_count <= 50
            if env["top_values"]:
                st.sample_values = [
                    {"value": t["value"], "count": t["count"],
                     "pct": round(t["count"] / total * 100, 1) if total else 0}
                    for t in env["top_values"]
                ]
            result[name] = st
        return result

    # --- Chart-axis classification / read-only --------------------------

    def classify_result_columns(self, columns: list, rows: list):
        """Delegate to the SQL-family default."""
        return classify_result_columns_sql(columns, rows)

    def enforce_read_only(self, query: str) -> None:
        """Refuse anything but one read-only Dremio statement (canonical error)."""
        raise_if_not_read_only(query)

    async def introspect_scope(self) -> dict:
        """Scope for access control: top-level sources and spaces."""
        databases: list[dict[str, Any]] = []
        try:
            for c in await self.list_catalogs():
                databases.append({"name": c, "schema_count": 0, "table_count": 0})
        except Exception as e:
            logger.warning("dremio introspect_scope failed: %s", e, exc_info=True)
        return {"databases": databases, "objects": []}


__all__ = [
    "DremioConnector",
    "DremioQueryError",
    "FlightTransport",
    "QueryResult",
    "quote_part",
    "quote_path",
    "split_path",
]
