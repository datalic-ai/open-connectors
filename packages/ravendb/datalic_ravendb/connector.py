"""RavenDB connector — RQL over the HTTP API via httpx, reads only.

A RavenDB *database* holds *collections*; a collection is this connector's
"table" (two-level object identity: database.collection). Every RQL text
passes :func:`datalic_ravendb.read_guard.enforce_read_only_rql` before it is
sent to ``POST /databases/{db}/queries``.

Note on side effects the guard cannot remove: a dynamic RQL query (one not
naming an index) makes RavenDB create or extend an *auto-index* for the
queried fields. That is the server's normal read path, not a document write.
"""

from __future__ import annotations

import json
import logging
import math
import re
import time
from collections import Counter
from typing import Any
from urllib.parse import quote

import httpx

from datalic_ravendb.read_guard import enforce_read_only_rql as _read_only_guard
from datalic_db_core.read_only import READ_ONLY_ERROR_MSG, ReadOnlyViolationError
from datalic_db_core import (
    ColumnInfo,
    ColumnRole,
    DatabaseStats,
    QueryResponse,
    SchemaResponse,
    TableStats,
    classify_result_columns_sql,
    normalize_type,
)
from datalic_db_core.read_guard import ReadOnlyQueryError

from datalic_ravendb.authoring import AUTHORING_GUIDANCE
from datalic_ravendb.read_guard import (
    RqlStatement,
    enforce_read_only_rql,
    enforce_rql_predicate,
    validate_field_path,
)

logger = logging.getLogger(__name__)

#: Token reported as ``QueryResponse.query_type``.
QUERY_LANGUAGE = "rql"

#: Column carrying each document's id (from ``@metadata.@id``).
ID_COLUMN = "@id"

_DB_NAME_RE = re.compile(r"^[A-Za-z0-9_][A-Za-z0-9_.\-]*$")
_GROUP_CAP = 10000
_SCAN_PAGE = 1000


class RavenDBError(RuntimeError):
    """A RavenDB HTTP call failed; carries the server's message."""


def _validate_db(name: Any) -> str:
    if not isinstance(name, str) or not _DB_NAME_RE.match(name):
        raise ValueError(f"invalid RavenDB database name: {name!r}")
    return name


def quote_collection(name: Any) -> str:
    """Single-quote a collection name for ``from '<name>'`` (escaping quotes)."""
    if not isinstance(name, str) or not name or any(c in name for c in "\r\n\0"):
        raise ValueError(f"invalid collection name: {name!r}")
    if name.startswith("@") and name != "@all_docs":
        raise ValueError(f"system collection {name!r} is not readable")
    if name == "@all_docs":
        return name
    return "'" + name.replace("\\", "\\\\").replace("'", "\\'") + "'"


class RavenDBConnector:
    """Read-only RavenDB connector: RQL reads, stats, column profiling."""

    database_type = "ravendb"
    #: This dialect's read guard, for db-core's ``enforce_read_only_native`` (the app and the SDK
    #: governance check query text with it before it reaches the connection).
    read_only_guard = staticmethod(_read_only_guard)
    # Query-writing note db-core hands the query author for this dialect.
    authoring_guidance = AUTHORING_GUIDANCE
    # database.collection — RavenDB has no schema level.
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
        self._db = _validate_db(config.get("database", ""))
        self._sample_size = int(config.get("sample_size", 100))
        self._analyze_max_docs = int(config.get("analyze_max_docs", 10000))

    # --- Connection ---

    def _base_url(self) -> str:
        url = self.config.get("url")
        if url:
            return str(url).rstrip("/")
        scheme = "https" if self.config.get("certificate_path") else "http"
        return f"{scheme}://{self.config.get('host', 'localhost')}:{self.config.get('port', 8080)}"

    async def connect(self) -> None:
        """Open the HTTP client (client certificate when configured) and ping the database."""
        if self._client is not None:
            return
        kwargs: dict[str, Any] = {
            "base_url": self._base_url(),
            "timeout": float(self.config.get("timeout", 30)),
            "headers": {"Accept": "application/json"},
        }
        cert = self.config.get("certificate_path")
        if cert:
            key = self.config.get("key_path")
            kwargs["cert"] = (cert, key) if key else cert
        ca = self.config.get("ca_path")
        kwargs["verify"] = ca if ca else self.config.get("verify_ssl", True)
        if self._transport is not None:
            kwargs["transport"] = self._transport
        self._client = httpx.AsyncClient(**kwargs)
        try:
            await self._collection_stats()
        except Exception:
            await self.disconnect()
            raise

    async def disconnect(self) -> None:
        """Close the HTTP client."""
        if self._client is not None:
            await self._client.aclose()
            self._client = None

    async def test_connection(self) -> bool:
        """Return True when the configured database answers."""
        try:
            await self.connect()
            await self._collection_stats()
            return True
        except Exception as e:
            logger.warning("[ravendb] test_connection failed: %s", e, exc_info=True)
            return False

    # --- HTTP helpers ---

    async def _request(
        self, method: str, path: str, *, json_body: Any = None,
        params: dict[str, Any] | None = None, timeout: float | None = None,
    ) -> Any:
        if self._client is None:
            await self.connect()
        assert self._client is not None
        kwargs: dict[str, Any] = {}
        if json_body is not None:
            kwargs["json"] = json_body
        if params:
            kwargs["params"] = params
        if timeout is not None:
            kwargs["timeout"] = timeout
        resp = await self._client.request(method, path, **kwargs)
        if resp.status_code >= 400:
            try:
                body = resp.json()
                detail = body.get("Message") or body.get("Error") or resp.text[:300]
            except ValueError:
                detail = resp.text[:300]
            raise RavenDBError(f"RavenDB {method} {path} failed ({resp.status_code}): {detail}")
        return resp.json() if resp.content else {}

    def _db_path(self, suffix: str) -> str:
        return f"/databases/{quote(self._db, safe='')}{suffix}"

    async def _collection_stats(self) -> dict[str, Any]:
        return await self._request("GET", self._db_path("/collections/stats"))

    async def _query(
        self, rql: str, parameters: dict[str, Any] | None = None,
        timeout: float | None = None,
    ) -> dict[str, Any]:
        """Guard and run one RQL text; return the raw response body."""
        enforce_read_only_rql(rql)
        body = {"Query": rql, "QueryParameters": parameters or {}}
        return await self._request("POST", self._db_path("/queries"), json_body=body,
                                   timeout=timeout)

    # --- Schema ---

    async def list_tables(self, schema: str | None = None) -> list[dict[str, Any]]:
        """Collections of the configured database (system ``@`` collections excluded)."""
        stats = await self._collection_stats()
        names = sorted(n for n in (stats.get("Collections") or {}) if not n.startswith("@"))
        return [{"name": n, "schema": self._db, "fully_qualified": n} for n in names]

    async def describe_table(self, table: str, schema: str | None = None) -> SchemaResponse:
        """Infer a collection's fields from its first ``sample_size`` documents."""
        data = await self._query(f"from {quote_collection(table)} limit {self._sample_size}")
        docs = [_serialize_doc(d) for d in data.get("Results", [])]
        fields: dict[str, dict[str, Any]] = {}
        for doc in docs:
            _extract_fields(doc, fields)
        columns = [ColumnInfo(name=ID_COLUMN, data_type=normalize_type("string"),
                              native_type="string", nullable=False, primary_key=True)]
        for name, info in sorted(fields.items()):
            if name == ID_COLUMN:
                continue
            types = info["types"]
            native = types.pop() if len(types) == 1 else ("mixed" if types else "null")
            columns.append(ColumnInfo(
                name=name, data_type=normalize_type(native), native_type=native,
                nullable=info["count"] < len(docs) or info["nulls"] > 0,
            ))
        return SchemaResponse(
            name=table, database_type=self.database_type, columns=columns,
            row_count=await self.count_rows(table), table_type="COLLECTION",
        )

    # --- Query ---

    async def execute_query(self, *args: Any, **kwargs: Any) -> QueryResponse:
        """Legacy alias for :meth:`execute`."""
        return await self.execute(*args, **kwargs)

    @staticmethod
    def _split_payload(query: Any) -> tuple[str, dict[str, Any]]:
        """Accept RQL text, or ``{"query": <rql>, "parameters": {...}}``."""
        if isinstance(query, dict):
            unknown = set(query) - {"query", "parameters"}
            if unknown:
                raise ReadOnlyQueryError(
                    f"RavenDB request keys {sorted(unknown)} are not allowed; "
                    'use {"query": "<rql>", "parameters": {...}}'
                )
            params = query.get("parameters") or {}
            if not isinstance(params, dict):
                raise ReadOnlyQueryError("'parameters' must be an object")
            return query.get("query"), params
        return query, {}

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
        """Run one RQL read; compose the grid sort and page window in RQL.

        Without its own ``limit`` the query gets ``limit <max_rows> offset
        <offset>``. With its own ``limit`` the rows are capped at
        ``max_rows`` and an extra ``offset`` is refused (RQL has one limit
        clause). ``order_by`` is inserted as an ``order by`` clause before
        ``load`` / ``select`` / ``include`` / ``limit``; a query that already
        sorts refuses it. Pages by offset, so ``cursor`` is ignored.
        """
        direction = _direction(order_dir)
        text, params = self._split_payload(query)
        stmt = enforce_read_only_rql(text)
        rql = compose_rql(stmt, max_rows=max_rows, offset=offset,
                          order_by=order_by, direction=direction)
        start = time.perf_counter()
        data = await self._query(rql, params,
                                 timeout=float(timeout_seconds) if timeout_seconds else None)
        rows = [_serialize_doc(d) for d in data.get("Results", [])][:max_rows]
        columns, rows = _tabulate(rows)
        total = data.get("TotalResults")
        shown = int(offset) + len(rows)
        return QueryResponse(
            columns=columns, rows=rows, row_count=len(rows),
            execution_time_ms=int((time.perf_counter() - start) * 1000),
            database_type=self.database_type, query=rql, query_type=QUERY_LANGUAGE,
            truncated=len(rows) >= max_rows or (isinstance(total, int) and total > shown
                                                and "limit" not in stmt.clauses),
            total_row_count=total if isinstance(total, int) and total >= 0 else None,
        )

    async def sample(self, table: str, limit: int = 5) -> QueryResponse:
        """First ``limit`` documents of a collection."""
        return await self.read_rows(table, limit)

    async def read_rows(
        self, table: str, limit: int, offset: int = 0,
        order_by: str | None = None, order_dir: str = "asc",
    ) -> QueryResponse:
        """Deterministic page of a collection, ordered by ``id()`` or ``order_by``."""
        direction = _direction(order_dir)
        coll = quote_collection(table)
        if order_by:
            return await self.execute(f"from {coll}", max_rows=int(limit), offset=int(offset),
                                      order_by=order_by, order_dir=direction)
        rql = f"from {coll} order by id(){' desc' if direction == 'desc' else ''}"
        return await self.execute(rql, max_rows=int(limit), offset=int(offset))

    async def count_rows(self, table: str, schema: str | None = None) -> int:
        """Exact document count of a collection (collection stats)."""
        quote_collection(table)
        stats = await self._collection_stats()
        return int((stats.get("Collections") or {}).get(table, 0))

    async def count_query(self, query: str | dict | list) -> int:
        """Exact number of results the query returns (``TotalResults`` of ``limit 0``)."""
        text, params = self._split_payload(query)
        stmt = enforce_read_only_rql(text)
        if "limit" in stmt.clauses or "offset" in stmt.clauses:
            data = await self._query(stmt.text, params)
            return len(data.get("Results", []))
        data = await self._query(f"{stmt.text} limit 0", params)
        return int(data.get("TotalResults") or 0)

    # --- Profiling ---

    async def analyze_column(
        self,
        table: str,
        column: str,
        where_clause: str | None = None,
        top_n: int = 10,
        schema: str | None = None,
    ) -> dict[str, Any]:
        """Single-field profile, aggregated by RavenDB itself where RQL allows.

        Without ``where_clause``: one ``group by <field>`` query returns every
        distinct value with its ``count()`` (capped at 10 000 groups); row
        and null counts come from the collection's document count, so
        documents missing the field count as null. In a group-by query RQL's
        ``where`` filters groups, not documents, so with ``where_clause`` (an
        RQL predicate, guarded) the field is projected over at most
        ``analyze_max_docs`` matching documents and counted here instead.
        ``schema`` is accepted for the shared protocol and ignored.
        """
        coll = quote_collection(table)
        field = validate_field_path(column)
        if isinstance(top_n, bool) or top_n < 1 or top_n > 100:
            raise ValueError(f"top_n must be in [1, 100]; got {top_n}")

        if where_clause:
            predicate = enforce_rql_predicate(where_clause)
            counts: Counter[str] = Counter()
            row_count = 0
            while row_count < self._analyze_max_docs:
                page = min(_SCAN_PAGE, self._analyze_max_docs - row_count)
                data = await self._query(
                    f"from {coll} where ({predicate}) select {field} as v "
                    f"limit {page} offset {row_count}")
                results = data.get("Results", [])
                for r in results:
                    counts[json.dumps(r.get("v"), sort_keys=True)] += 1
                row_count += len(results)
                if len(results) < page:
                    break
            pairs = [(json.loads(k), c) for k, c in counts.items()]
            return envelope_from_counts(pairs, row_count, top_n)

        data = await self._query(
            f"from {coll} group by {field} select key() as v, count() as n limit {_GROUP_CAP}")
        pairs = [(r.get("v"), int(r.get("n") or 0)) for r in data.get("Results", [])]
        row_count = await self.count_rows(table)
        envelope = envelope_from_counts(pairs, row_count, top_n)
        total_groups = data.get("TotalResults")
        if isinstance(total_groups, int) and total_groups > len(pairs):
            # More groups than fetched: distinct is exact, value stats are partial.
            envelope["distinct_count"] = total_groups
            envelope["cardinality_ratio"] = total_groups / row_count if row_count else 0.0
            envelope["mean"] = envelope["stddev"] = None
            envelope["top_values_skipped_reason"] = (
                f"high cardinality ({total_groups:,} distinct > threshold {top_n * 10:,}); "
                "top-N sample is not representative — filter with where_clause and re-run"
            )
        return envelope

    # --- Metadata ---

    async def get_version(self) -> str:
        """``RavenDB <full version>`` from ``GET /build/version``."""
        info = await self._request("GET", "/build/version")
        return f"RavenDB {info.get('FullVersion') or info.get('ProductVersion', 'unknown')}"

    async def get_database_stats(self) -> DatabaseStats:
        """Database stats from ``GET /databases/{db}/stats``."""
        stats = await self._request("GET", self._db_path("/stats"))
        colls = await self.list_tables()
        size = stats.get("SizeOnDisk") or {}
        return DatabaseStats(
            database_name=self._db, database_type=self.database_type,
            version=await self.get_version(),
            total_size=size.get("HumaneSize"), total_size_bytes=size.get("SizeInBytes"),
            table_count=len(colls),
            extra={"documents": stats.get("CountOfDocuments"),
                   "indexes": stats.get("CountOfIndexes"),
                   "stale_indexes": len(stats.get("StaleIndexes") or [])},
        )

    async def get_table_stats(self, table: str, schema: str | None = None) -> TableStats:
        """Document count of one collection."""
        return TableStats(name=table, row_count=await self.count_rows(table))

    # --- Chart roles / access control ---

    def classify_result_columns(self, columns: list[Any], rows: list[list[Any]]) -> list[ColumnRole]:
        """SQL-family default chart-role classification."""
        return list(classify_result_columns_sql(columns, rows))

    def enforce_read_only(self, query: Any) -> None:
        """Raise ``ReadOnlyViolationError`` unless ``query`` is a guarded RQL read."""
        try:
            text, _ = self._split_payload(query)
            enforce_read_only_rql(text)
        except ReadOnlyQueryError as e:
            raise ReadOnlyViolationError(READ_ONLY_ERROR_MSG) from e

    async def introspect_scope(self) -> dict:
        """The configured database and its collections for the access wizard."""
        tables = await self.list_tables()
        return {
            "databases": [{"name": self._db, "schema_count": 0, "table_count": len(tables)}],
            "objects": [
                {"database": self._db, "schema": None, "name": t["name"],
                 "object_type": "collection", "is_writable_target": False,
                 "is_federation_route": False}
                for t in tables
            ],
        }


# --- Composition and helpers ---

def compose_rql(
    stmt: RqlStatement, *, max_rows: int, offset: int = 0,
    order_by: str | None = None, direction: str = "asc",
) -> str:
    """Add the grid's sort and page window to a guarded statement, in RQL clause order."""
    text = stmt.text
    if order_by:
        if "order" in stmt.clauses:
            raise ValueError("the query already has an 'order by'; a grid sort cannot be added")
        # A dynamic RQL sort without a type compares terms as strings, so
        # mixed numbers came back as 97.5, 82.5, 7.5, 67.5, 6. The grid does
        # not know the field's type; alphanumeric (natural) ordering sorts
        # numbers and text sensibly in one rule.
        clause = (f" order by {validate_field_path(order_by)} as alphanumeric"
                  f"{' desc' if direction == 'desc' else ''} ")
        later = [stmt.clauses[k] for k in ("load", "select", "include", "limit", "offset")
                 if k in stmt.clauses]
        cut = min(later) if later else len(text)
        text = f"{text[:cut].rstrip()}{clause}{text[cut:]}".rstrip()
    if "limit" in stmt.clauses or "offset" in stmt.clauses:
        if offset:
            raise ValueError("the query has its own limit/offset; page it by editing that clause")
        return text
    suffix = f" limit {int(max_rows)}"
    if offset:
        suffix += f" offset {int(offset)}"
    return text + suffix


def _direction(order_dir: str | None) -> str:
    direction = (order_dir or "asc").lower()
    if direction not in ("asc", "desc"):
        raise ValueError(f"unknown sort direction: {order_dir!r} (expected 'asc' or 'desc')")
    return direction


def json_type_name(value: Any) -> str:
    """JSON type name of a decoded value (``integer``/``double`` split numbers)."""
    if value is None:
        return "null"
    if isinstance(value, bool):
        return "boolean"
    if isinstance(value, int):
        return "integer"
    if isinstance(value, float):
        return "double"
    if isinstance(value, str):
        return "string"
    if isinstance(value, list):
        return "array"
    if isinstance(value, dict):
        return "object"
    raise ValueError(f"unknown JSON value type: {type(value).__name__}")


def _serialize_doc(doc: dict[str, Any]) -> dict[str, Any]:
    """Lift ``@metadata.@id`` into the ``@id`` column; drop the rest of the metadata."""
    out: dict[str, Any] = {}
    meta = doc.get("@metadata")
    if isinstance(meta, dict) and meta.get("@id"):
        out[ID_COLUMN] = meta["@id"]
    for k, v in doc.items():
        if k != "@metadata":
            out[k] = v
    return out


def _extract_fields(doc: dict, fields: dict[str, dict[str, Any]], prefix: str = "") -> None:
    for key, value in doc.items():
        name = f"{prefix}.{key}" if prefix else key
        info = fields.setdefault(name, {"types": set(), "count": 0, "nulls": 0})
        info["count"] += 1
        if value is None:
            info["nulls"] += 1
        else:
            info["types"].add(json_type_name(value))
        if isinstance(value, dict) and not prefix:
            _extract_fields(value, fields, name)


def _tabulate(rows: list[dict[str, Any]]) -> tuple[list[str], list[dict[str, Any]]]:
    columns: list[str] = []
    seen: set[str] = set()
    for r in rows:
        for k in r:
            if k not in seen:
                seen.add(k)
                columns.append(k)
    return columns, [{c: r.get(c) for c in columns} for r in rows]


def envelope_from_counts(
    pairs: list[tuple[Any, int]], row_count: int, top_n: int,
) -> dict[str, Any]:
    """Build the analyze_column envelope from ``(value, count)`` pairs.

    ``row_count`` is the population size; documents not covered by a
    non-null pair count as null.
    """
    present = [(v, c) for v, c in pairs if v is not None and c > 0]
    non_null = sum(c for _, c in present)
    row_count = max(row_count, non_null)
    distinct = len(present)
    first = present[0][0] if present else None
    if not present:
        inferred = "unknown"
    elif isinstance(first, bool):
        inferred = "boolean"
    elif isinstance(first, (int, float)):
        inferred = "numeric"
    elif isinstance(first, str):
        inferred = "string"
    else:
        inferred = "other"

    min_v = max_v = mean = stddev = None
    if inferred == "numeric":
        nums = [(float(v), c) for v, c in present
                if isinstance(v, (int, float)) and not isinstance(v, bool)]
        weight = sum(c for _, c in nums)
        if weight:
            min_v = min(v for v, _ in nums)
            max_v = max(v for v, _ in nums)
            mean = sum(v * c for v, c in nums) / weight
            if weight > 1:
                stddev = math.sqrt(sum(c * (v - mean) ** 2 for v, c in nums) / (weight - 1))
    elif inferred in ("string", "boolean"):
        same = [v for v, _ in present if type(v) is type(first)]
        min_v, max_v = min(same), max(same)

    ranked = sorted(present, key=lambda p: (-p[1], json.dumps(p[0], sort_keys=True)))
    envelope: dict[str, Any] = {
        "row_count": row_count,
        "non_null_count": non_null,
        "null_count": row_count - non_null,
        "null_rate": ((row_count - non_null) / row_count) if row_count else 0.0,
        "distinct_count": distinct,
        "cardinality_ratio": (distinct / row_count) if row_count else 0.0,
        "min": min_v,
        "max": max_v,
        "mean": mean,
        "stddev": stddev,
        "top_values": [{"value": v, "count": c} for v, c in ranked[:top_n]],
        "top_values_skipped_reason": None,
        "inferred_type": inferred,
        "schema_type": json_type_name(first) if present else None,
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
