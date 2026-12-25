"""
QuestDB connector — read-only SQL over QuestDB's HTTP API.

QuestDB serves SQL over three protocols (HTTP REST, Postgres wire, ILP for
ingest). This driver uses the HTTP ``/exec`` endpoint: it returns column
names, QuestDB column types and a row dataset in one JSON document, needs no
native client library, and can be put in read-only mode server-side
(``http.security.readonly=true``).

Every statement — the model's and the ones this driver composes — passes
:func:`datalic_questdb.read_guard.enforce_read_only_questdb` before it is
sent.
"""

from __future__ import annotations

import base64
import logging
import math
import re
import time
from datetime import date, datetime
from decimal import Decimal
from typing import Any

import httpx
from datalic_db_core.read_only import READ_ONLY_ERROR_MSG, ReadOnlyViolationError
from datalic_db_core import (
    ColumnInfo,
    ColumnRole,
    DatabaseStats,
    ExplainResult,
    QueryResponse,
    SchemaResponse,
    TableStats,
    classify_result_columns_sql,
    normalize_type,
)
from datalic_db_core.read_guard import ReadOnlyQueryError
from datalic_db_core.result_rows import row_get

from datalic_questdb.authoring import AUTHORING_GUIDANCE
from datalic_questdb.read_guard import enforce_read_only_questdb, statement_kind

logger = logging.getLogger(__name__)

#: QuestDB column types → the normalized db-core vocabulary. Types the shared
#: ``normalize_type`` patterns would mis-read (SYMBOL, IPV4, GEOHASH, LONG256)
#: are mapped here first.
QUESTDB_TYPE_MAP: dict[str, str] = {
    "BOOLEAN": "boolean",
    "BYTE": "integer",
    "SHORT": "integer",
    "CHAR": "string",
    "INT": "integer",
    "LONG": "integer",
    "FLOAT": "float",
    "DOUBLE": "float",
    "DATE": "datetime",
    "TIMESTAMP": "datetime",
    "TIMESTAMP_NS": "datetime",
    "SYMBOL": "string",
    "STRING": "string",
    "VARCHAR": "string",
    "UUID": "uuid",
    "IPV4": "string",
    "LONG256": "string",
    "BINARY": "binary",
    "INTERVAL": "string",
}

_NUMERIC_TYPES = frozenset({"BYTE", "SHORT", "INT", "LONG", "FLOAT", "DOUBLE"})
_TEMPORAL_TYPES = frozenset({"DATE", "TIMESTAMP", "TIMESTAMP_NS"})
_ORDERABLE_TYPES = _NUMERIC_TYPES | _TEMPORAL_TYPES
_STRING_TYPES = frozenset({"SYMBOL", "STRING", "VARCHAR", "CHAR", "UUID", "IPV4", "LONG256"})

#: Tables QuestDB creates for itself.
_SYSTEM_TABLE_PREFIXES = ("sys.", "telemetry", "_query_trace")

_VERSION_RE = re.compile(r"QuestDB\s+([0-9][\w.\-]*)")


def normalize_questdb_type(native: str) -> str:
    """Map a QuestDB column type (``SYMBOL``, ``GEOHASH(8c)``, ``DOUBLE[]``) to the shared vocabulary."""
    if not native:
        return "unknown"
    t = native.strip().upper()
    if t.endswith("[]"):
        return "array"
    if t.startswith("GEOHASH"):
        return "string"
    if t.startswith("DECIMAL"):
        return "decimal"
    if t in QUESTDB_TYPE_MAP:
        return QUESTDB_TYPE_MAP[t]
    return normalize_type(native)


def quote_ident(name: str) -> str:
    """Double-quote a QuestDB table/column name; refuse names that cannot be quoted safely."""
    if not isinstance(name, str) or not name.strip():
        raise ValueError(f"invalid QuestDB identifier: {name!r}")
    if '"' in name or any(ord(ch) < 32 for ch in name):
        raise ValueError(f"invalid QuestDB identifier: {name!r}")
    return f'"{name}"'


def quote_literal(value: str) -> str:
    """Single-quote a QuestDB string literal (doubling embedded quotes)."""
    if any(ord(ch) < 32 for ch in value):
        raise ValueError(f"invalid QuestDB literal: {value!r}")
    return "'" + value.replace("'", "''") + "'"


def _json_safe(value: Any) -> Any:
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    if isinstance(value, Decimal):
        return float(value)
    if isinstance(value, (bytes, bytearray)):
        return base64.b64encode(bytes(value)).decode("ascii")
    return value


class QuestDBError(RuntimeError):
    """Raised when QuestDB answers a statement with an error document."""


class QuestDBConnector:
    """Read-only QuestDB connector (HTTP ``/exec``)."""

    database_type = "questdb"
    authoring_guidance = AUTHORING_GUIDANCE
    # A QuestDB table is addressed by its bare name inside the one
    # database the server hosts — no schema level.
    OBJECT_REF_LEVELS = 2

    def __init__(
        self,
        config: dict[str, Any],
        *,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self.config = config
        self._transport = transport
        self._client: httpx.AsyncClient | None = None
        self._database = config.get("database") or "qdb"
        self._timeout = float(config.get("timeout_seconds") or 30)

    # --- Connection ---

    def _base_url(self) -> str:
        url = self.config.get("url")
        if url:
            return str(url).rstrip("/")
        scheme = "https" if self.config.get("tls") else "http"
        host = self.config.get("host") or "localhost"
        port = int(self.config.get("port") or 9000)
        return f"{scheme}://{host}:{port}"

    def _auth_headers(self) -> dict[str, str]:
        token = self.config.get("token")
        if token:
            return {"Authorization": f"Bearer {token}"}
        return {}

    async def connect(self) -> None:
        """Open the HTTP client and verify the server answers."""
        if self._client is not None:
            return
        user = self.config.get("username") or self.config.get("user")
        password = self.config.get("password") or ""
        auth = httpx.BasicAuth(user, password) if user else None
        self._client = httpx.AsyncClient(
            base_url=self._base_url(),
            auth=auth,
            headers=self._auth_headers(),
            timeout=self._timeout,
            transport=self._transport,
            verify=self.config.get("verify_tls", True),
        )
        try:
            await self._exec("SELECT 1")
        except Exception:
            await self.disconnect()
            raise

    async def disconnect(self) -> None:
        """Close the HTTP client."""
        if self._client is not None:
            await self._client.aclose()
            self._client = None

    async def test_connection(self) -> bool:
        """Return True when ``SELECT 1`` succeeds."""
        try:
            if self._client is None:
                await self.connect()
            await self._exec("SELECT 1")
            return True
        except Exception as e:
            logger.warning("[questdb.test_connection] connection check failed: %s", e, exc_info=True)
            return False

    async def _ensure(self) -> httpx.AsyncClient:
        if self._client is None:
            await self.connect()
        assert self._client is not None
        return self._client

    async def _exec(
        self,
        sql: str,
        *,
        lo: int | None = None,
        hi: int | None = None,
        timeout_seconds: int | None = None,
    ) -> dict[str, Any]:
        """Guard then run one statement; return the raw /exec JSON document."""
        statement = enforce_read_only_questdb(sql)
        client = self._client
        if client is None:
            client = await self._ensure()
        params: dict[str, str] = {"query": statement}
        if hi is not None:
            # ``lo`` is a 0-based offset and ``hi`` an exclusive end; the /exec
            # ``limit=a,b`` window is 1-based and inclusive (``limit=195,200``
            # returns six rows), so shift the start by one.
            params["limit"] = f"{int(lo or 0) + 1},{int(hi)}"
        headers = {}
        if timeout_seconds:
            headers["Statement-Timeout"] = str(int(timeout_seconds) * 1000)
        resp = await client.get("/exec", params=params, headers=headers)
        try:
            body = resp.json()
        except ValueError as e:
            raise QuestDBError(
                f"QuestDB returned a non-JSON response (HTTP {resp.status_code}): {resp.text[:300]}"
            ) from e
        if resp.status_code >= 400 or "error" in body:
            msg = body.get("error") if isinstance(body, dict) else None
            pos = body.get("position") if isinstance(body, dict) else None
            raise QuestDBError(
                f"QuestDB query failed (HTTP {resp.status_code}): {msg or resp.text[:300]}"
                + (f" at position {pos}" if pos is not None else "")
            )
        return body

    async def _rows(self, sql: str, **kw: Any) -> list[dict[str, Any]]:
        body = await self._exec(sql, **kw)
        return _dataset_rows(body)

    # --- Schema ---

    async def _table_rows(self) -> list[dict[str, Any]]:
        rows = await self._rows("SELECT * FROM tables()")
        out = []
        for r in rows:
            name = row_get(r, "table_name", "name", default=None)
            if not name or str(name).startswith(_SYSTEM_TABLE_PREFIXES):
                continue
            out.append(r)
        return out

    async def list_tables(self, schema: str | None = None) -> list[dict[str, Any]]:
        """List user tables with their bare and quoted names."""
        rows = await self._table_rows()
        names = sorted(str(row_get(r, "table_name", "name")) for r in rows)
        return [
            {"name": n, "schema": self._database, "fully_qualified": quote_ident(n)}
            for n in names
        ]

    async def _columns(self, table: str) -> list[dict[str, Any]]:
        return await self._rows(f"SELECT * FROM table_columns({quote_literal(table)})")

    async def describe_table(self, table: str, schema: str | None = None) -> SchemaResponse:
        """Columns from ``table_columns()`` plus an exact row count."""
        cols = await self._columns(table)
        columns = []
        for c in cols:
            native = str(row_get(c, "type", default="") or "")
            designated = bool(row_get(c, "designated", default=False))
            columns.append(ColumnInfo(
                name=str(row_get(c, "column", "name")),
                data_type=normalize_questdb_type(native),
                native_type=native,
                nullable=not designated,
                description="designated timestamp" if designated else None,
            ))
        count = await self.count_rows(table)
        return SchemaResponse(
            name=table, database_type=self.database_type, columns=columns,
            row_count=count, table_type="TABLE",
        )

    async def _column_type(self, table: str, column: str) -> str | None:
        for c in await self._columns(table):
            if str(row_get(c, "column", "name")) == column:
                return str(row_get(c, "type", default="") or "").upper()
        return None

    # --- Query ---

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
        cursor: str | None = None,
    ) -> QueryResponse:
        """Run one read-only statement; page with the /exec ``limit`` window."""
        if not isinstance(query, str):
            raise ValueError(
                f"QuestDB expects a SQL string, got {type(query).__name__}"
            )
        direction = _sort_direction(order_dir)
        statement = enforce_read_only_questdb(query)
        if order_by:
            if statement_kind(statement) not in ("SELECT", "WITH"):
                raise ValueError("order_by applies to SELECT / WITH queries only")
            statement = (
                f"SELECT * FROM ({statement}) ORDER BY {quote_ident(order_by)} {direction}"
            )
        start = time.perf_counter()
        lo = max(int(offset or 0), 0)
        body = await self._exec(
            statement, lo=lo, hi=lo + int(max_rows) + 1, timeout_seconds=timeout_seconds,
        )
        rows = _dataset_rows(body)
        truncated = len(rows) > max_rows
        rows = rows[:max_rows]
        columns = [c["name"] for c in body.get("columns", [])]
        elapsed = int((time.perf_counter() - start) * 1000)
        return QueryResponse(
            columns=columns, rows=rows, row_count=len(rows),
            execution_time_ms=elapsed, database_type=self.database_type,
            query=statement, query_type="sql", truncated=truncated,
        )

    async def count_query(self, query: str | dict | list) -> int:
        """Exact row count of a SELECT / WITH result: ``SELECT count() FROM (<q>)``."""
        if not isinstance(query, str):
            raise ValueError(f"QuestDB expects a SQL string, got {type(query).__name__}")
        statement = enforce_read_only_questdb(query)
        if statement_kind(statement) not in ("SELECT", "WITH"):
            raise ValueError("count_query applies to SELECT / WITH queries only")
        rows = await self._rows(f"SELECT count() AS n FROM ({statement})")
        return int(rows[0]["n"]) if rows else 0

    async def explain(self, query: str | dict | list, analyze: bool = False) -> ExplainResult:
        """QuestDB ``EXPLAIN`` — plans only; ``analyze`` is not supported."""
        if analyze:
            raise ValueError("QuestDB has no EXPLAIN ANALYZE; use analyze=False")
        if not isinstance(query, str):
            raise ValueError(f"QuestDB expects a SQL string, got {type(query).__name__}")
        statement = enforce_read_only_questdb(query)
        if statement_kind(statement) != "EXPLAIN":
            statement = f"EXPLAIN {statement}"
        rows = await self._rows(statement)
        lines = [str(next(iter(r.values()))) for r in rows if r]
        return ExplainResult(plan_text="\n".join(lines))

    async def sample(self, table: str, limit: int = 5) -> QueryResponse:
        """The most recent ``limit`` rows (QuestDB's negative LIMIT reads from the end)."""
        sql = f"SELECT * FROM {quote_ident(table)} LIMIT -{int(limit)}"
        return await self.execute(sql, max_rows=int(limit))

    async def read_rows(
        self,
        table: str,
        limit: int,
        offset: int = 0,
        order_by: str | None = None,
        order_dir: str = "asc",
    ) -> QueryResponse:
        """Deterministic page of rows in storage (designated-timestamp) order or ``order_by``."""
        direction = _sort_direction(order_dir)
        sql = f"SELECT * FROM {quote_ident(table)}"
        if order_by:
            sql += f" ORDER BY {quote_ident(order_by)} {direction}"
        body = await self._exec(sql, lo=int(offset), hi=int(offset) + int(limit))
        rows = _dataset_rows(body)
        return QueryResponse(
            columns=[c["name"] for c in body.get("columns", [])], rows=rows,
            row_count=len(rows), database_type=self.database_type, query=sql,
            query_type="sql",
        )

    async def count_rows(self, table: str, schema: str | None = None) -> int:
        """Exact ``count()`` of a table."""
        rows = await self._rows(f"SELECT count() AS n FROM {quote_ident(table)}")
        return int(rows[0]["n"]) if rows else 0

    # --- analyze_column ---

    async def analyze_column(
        self,
        table: str,
        column: str,
        where_clause: str | None = None,
        top_n: int = 10,
        schema: str | None = None,
    ) -> dict[str, Any]:
        """Single-column profile computed with QuestDB aggregates.

        ``where_clause`` is a QuestDB boolean expression (no ``WHERE``
        keyword); it is guarded as part of the composed statement.
        ``schema`` is accepted for the shared protocol and ignored.
        """
        if isinstance(top_n, bool) or not isinstance(top_n, int) or not 1 <= top_n <= 100:
            raise ValueError(f"top_n must be in [1, 100]; got {top_n!r}")
        qt, qc = quote_ident(table), quote_ident(column)
        native = await self._column_type(table, column)
        if native is None:
            raise ValueError(f"column {column!r} not found in table {table!r}")
        cond = f"({where_clause})" if where_clause and where_clause.strip() else None
        if cond is not None:
            # Fail fast with the guard's message if the filter is not a pure read.
            enforce_read_only_questdb(f"SELECT 1 FROM {qt} WHERE {cond}")

        def where(*parts: str | None) -> str:
            got = [p for p in parts if p]
            return (" WHERE " + " AND ".join(got)) if got else ""

        # BOOLEAN columns cannot hold NULL in QuestDB (they default to false).
        not_null = None if native == "BOOLEAN" else f"{qc} IS NOT NULL"

        total = await self._rows(f"SELECT count() AS n FROM {qt}{where(cond)}")
        row_count = int(total[0]["n"]) if total else 0
        nn = await self._rows(f"SELECT count() AS n FROM {qt}{where(not_null, cond)}")
        non_null = int(nn[0]["n"]) if nn else 0
        dc = await self._rows(
            f"SELECT count() AS n FROM (SELECT DISTINCT {qc} FROM {qt}{where(not_null, cond)})"
        )
        distinct = int(dc[0]["n"]) if dc else 0

        min_v = max_v = mean = stddev = None
        if native in _ORDERABLE_TYPES:
            aggs = f"min({qc}) AS mn, max({qc}) AS mx"
            if native in _NUMERIC_TYPES:
                aggs += f", avg({qc}) AS mean, stddev_samp({qc}) AS sd"
            core = await self._rows(f"SELECT {aggs} FROM {qt}{where(not_null, cond)}")
            if core:
                min_v, max_v = core[0].get("mn"), core[0].get("mx")
                mean, stddev = core[0].get("mean"), core[0].get("sd")

        top = await self._rows(
            f"SELECT {qc} AS v, count() AS cnt FROM {qt}{where(not_null, cond)} "
            f"GROUP BY {qc} ORDER BY cnt DESC LIMIT {int(top_n)}"
        )
        top_values: list[dict[str, Any]] | None = [
            {"value": _json_safe(r.get("v")), "count": int(r.get("cnt") or 0)} for r in top
        ]

        if native in _NUMERIC_TYPES:
            inferred = "numeric"
        elif native in _TEMPORAL_TYPES:
            inferred = "datetime"
        elif native == "BOOLEAN":
            inferred = "boolean"
        elif native in _STRING_TYPES:
            inferred = "string"
        else:
            inferred = "other"

        null_count = max(row_count - non_null, 0)
        envelope: dict[str, Any] = {
            "row_count": row_count,
            "non_null_count": non_null,
            "null_count": null_count,
            "null_rate": (null_count / row_count) if row_count else 0.0,
            "distinct_count": distinct,
            "cardinality_ratio": (distinct / row_count) if row_count else 0.0,
            "min": _json_safe(min_v),
            "max": _json_safe(max_v),
            "mean": _float_or_none(mean),
            "stddev": _float_or_none(stddev),
            "top_values": top_values,
            "top_values_skipped_reason": None,
            "inferred_type": inferred,
            "schema_type": native,
        }
        if distinct > top_n * 10:
            envelope["top_values_skipped_reason"] = (
                f"high cardinality ({distinct:,} distinct > threshold {top_n * 10:,}); "
                "top-N sample is not representative — filter with where_clause and re-run"
            )
        elif distinct == 0:
            envelope["top_values"] = None
            envelope["top_values_skipped_reason"] = "field has zero distinct values"
        return envelope

    # --- Metadata ---

    async def get_version(self) -> str:
        """``QuestDB <version>`` parsed from ``build()``."""
        rows = await self._rows("SELECT build() AS b")
        raw = str(rows[0].get("b")) if rows else ""
        m = _VERSION_RE.search(raw)
        return f"QuestDB {m.group(1)}" if m else (raw or "QuestDB unknown")

    async def get_database_stats(self) -> DatabaseStats:
        """Table count (and WAL / materialized-view split) from ``tables()``."""
        rows = await self._table_rows()
        wal = sum(1 for r in rows if row_get(r, "walEnabled", default=False) is True)
        return DatabaseStats(
            database_name=self._database,
            database_type=self.database_type,
            version=await self.get_version(),
            table_count=len(rows),
            extra={"wal_tables": wal},
        )

    async def get_table_stats(self, table: str, schema: str | None = None) -> TableStats:
        """Row count and disk size summed over ``table_partitions()``."""
        parts = await self._rows(f"SELECT * FROM table_partitions({quote_literal(table)})")
        rows_total = sum(int(row_get(p, "numRows", default=0) or 0) for p in parts)
        size = sum(int(row_get(p, "diskSize", default=0) or 0) for p in parts)
        last = max(
            (str(row_get(p, "maxTimestamp", default="") or "") for p in parts), default=""
        )
        return TableStats(
            name=table, row_count=rows_total, total_size=_format_bytes(size),
            total_size_bytes=size, last_modified=last or None,
            extra={"partitions": len(parts)},
        )

    # --- Chart classification / access control ---

    def classify_result_columns(self, columns: list[Any], rows: list[list[Any]]) -> list[ColumnRole]:
        """Delegate to the SQL-family default."""
        return classify_result_columns_sql(columns, rows)

    def enforce_read_only(self, query: Any) -> None:
        """Raise ReadOnlyViolationError when ``query`` is not a single read."""
        try:
            enforce_read_only_questdb(query)
        except ReadOnlyQueryError as e:
            raise ReadOnlyViolationError(READ_ONLY_ERROR_MSG) from e

    async def introspect_scope(self) -> dict:
        """One database; tables (and materialized views) as leaf objects."""
        rows = await self._table_rows()
        objects = []
        for r in rows:
            is_view = row_get(r, "matView", default=False) is True
            objects.append({
                "database": self._database,
                "schema": None,
                "name": str(row_get(r, "table_name", "name")),
                "object_type": "materialized_view" if is_view else "table",
                "is_writable_target": False,
                "is_federation_route": False,
            })
        return {
            "databases": [{"name": self._database, "schema_count": 1, "table_count": len(objects)}],
            "objects": objects,
        }


def _dataset_rows(body: dict[str, Any]) -> list[dict[str, Any]]:
    """Zip ``columns`` and ``dataset`` of an /exec document into row dicts."""
    cols = [c.get("name") for c in body.get("columns", [])]
    return [
        {name: _json_safe(v) for name, v in zip(cols, row)}
        for row in body.get("dataset", [])
    ]


def _sort_direction(order_dir: str) -> str:
    direction = (order_dir or "asc").lower()
    if direction == "asc":
        return "ASC"
    if direction == "desc":
        return "DESC"
    raise ValueError(f"unknown sort direction: {order_dir!r} (expected 'asc' or 'desc')")


def _float_or_none(v: Any) -> float | None:
    if v is None or isinstance(v, bool):
        return None
    try:
        f = float(v)
    except (TypeError, ValueError):
        return None
    return None if math.isnan(f) else f  # NaN is QuestDB numeric null


def _format_bytes(n: float) -> str:
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if n < 1024:
            return f"{n:.1f} {unit}" if n != int(n) else f"{int(n)} {unit}"
        n /= 1024
    return f"{n:.1f} PB"


__all__ = [
    "QUESTDB_TYPE_MAP",
    "QuestDBConnector",
    "QuestDBError",
    "normalize_questdb_type",
    "quote_ident",
    "quote_literal",
]
