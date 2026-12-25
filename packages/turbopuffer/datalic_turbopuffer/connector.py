"""turbopuffer connector — read-only REST client with the datalic-db-core interface.

turbopuffer stores rows (an id, an optional vector, attributes) in
*namespaces*. Mapping onto the universal ``DatabaseConnector`` contract:

- ``list_tables``    -> namespaces (``GET /v1/namespaces``, cursor-paged)
- ``describe_table`` -> the namespace schema (``GET /v1/namespaces/<ns>/schema``):
                        attribute types, filterable / full-text flags, the vector
- ``execute``        -> one JSON query body POSTed to ``/v2/namespaces/<ns>/query``
                        after :mod:`read_guard`; aggregates become rows
- ``vector_search``  -> ``rank_by: ["vector", "ANN", [...]]`` with filters
- ``analyze_column`` -> grouped ``Count`` aggregates, a null count and
                        min / max via ordered queries

Every HTTP call passes :func:`read_guard.check_endpoint` first.
"""

from __future__ import annotations

import json
import logging
import time
from typing import Any

import httpx

from datalic_turbopuffer.read_guard import validate_query as _read_only_guard
from datalic_db_core import ColumnInfo, DatabaseStats, QueryResponse, SchemaResponse, TableStats
from datalic_db_core import normalize_type

from datalic_turbopuffer.aggregations import aggregate_rows, columns_of, document_rows
from datalic_turbopuffer.authoring import AUTHORING_GUIDANCE
from datalic_turbopuffer.filters import compile_filter
from datalic_turbopuffer.read_guard import check_endpoint, check_namespace, validate_query

logger = logging.getLogger(__name__)

#: turbopuffer's per-query row / group cap.
MAX_TOP_K = 1200

_EMBED_TEXT_MSG = (
    "query contains an unresolved 'embed_text' key. The driver never calls "
    "an embedding model — text-to-vector resolution happens above the driver."
)

# turbopuffer attribute types -> a spelling db-core's normalizer understands.
_TYPE_ALIASES = {"string": "string", "int": "bigint", "uint": "bigint", "float": "double",
                 "bool": "boolean", "uuid": "uuid", "datetime": "datetime"}


class TurbopufferError(RuntimeError):
    """The API answered with an error status."""

    def __init__(self, status: int, message: str) -> None:
        super().__init__(f"turbopuffer {status}: {message}")
        self.status = status


class TurbopufferConnector:
    """Read-only turbopuffer connector: ordered / BM25 / ANN queries and aggregates."""

    database_type = "turbopuffer"
    #: This dialect's read guard, for db-core's ``enforce_read_only_native`` (the app and the SDK
    #: governance check query text with it before it reaches the connection).
    read_only_guard = staticmethod(_read_only_guard)
    authoring_guidance = AUTHORING_GUIDANCE
    # An object is a bare namespace name — no database, no schema.
    OBJECT_REF_LEVELS = 1

    def __init__(
        self, config: dict[str, Any], *, transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self.config = config
        self._transport = transport
        self._client: httpx.AsyncClient | None = None

    # --- Connection ---

    def _base_url(self) -> str:
        if self.config.get("base_url"):
            return str(self.config["base_url"]).rstrip("/")
        region = self.config.get("region", "gcp-us-central1")
        return f"https://{region}.turbopuffer.com"

    async def connect(self) -> None:
        """Open the HTTP client and prove the key works."""
        if self._client is not None:
            return
        if not self.config.get("api_key"):
            raise ValueError("turbopuffer connection needs api_key")
        self._client = httpx.AsyncClient(
            base_url=self._base_url(),
            headers={"Authorization": f"Bearer {self.config['api_key']}",
                     "Content-Type": "application/json"},
            timeout=float(self.config.get("timeout", 60)), transport=self._transport,
        )
        configured = self.config.get("namespaces")
        if configured:
            await self._request("GET", f"/v1/namespaces/{check_namespace(configured[0])}/metadata")
        else:
            await self._request("GET", "/v1/namespaces", params={"page_size": 1})

    async def disconnect(self) -> None:
        """Close the HTTP client."""
        if self._client is not None:
            await self._client.aclose()
            self._client = None

    async def test_connection(self) -> bool:
        """True when the key can read."""
        try:
            await self.connect()
            return True
        except Exception as e:
            logger.warning("[turbopuffer.test_connection] failed: %s", e, exc_info=True)
            return False

    async def _request(self, method: str, path: str, body: dict | None = None,
                       params: dict | None = None) -> Any:
        """Send one allowlisted request; return the decoded JSON body."""
        check_endpoint(method, path)
        if self._client is None:
            await self.connect()
        resp = await self._client.request(method, path, json=body, params=params)
        if resp.status_code >= 400:
            try:
                message = resp.json().get("error", resp.text)
            except ValueError:
                message = resp.text
            raise TurbopufferError(resp.status_code, str(message))
        return resp.json() if resp.content else {}

    async def _query(self, namespace: str, body: dict[str, Any]) -> dict[str, Any]:
        request = validate_query({"namespace": namespace, **body})
        return await self._request("POST", f"/v2/namespaces/{request.namespace}/query",
                                   request.body)

    # --- Schema ---

    async def list_tables(self, schema: str | None = None) -> list[dict[str, Any]]:
        """Namespaces (cursor-paged), or the configured ``namespaces`` list."""
        if self.config.get("namespaces"):
            names = [check_namespace(n) for n in self.config["namespaces"]]
        else:
            names, cursor = [], None
            while True:
                params: dict[str, Any] = {"page_size": 1000}
                if self.config.get("namespace_prefix"):
                    params["prefix"] = self.config["namespace_prefix"]
                if cursor:
                    params["cursor"] = cursor
                out = await self._request("GET", "/v1/namespaces", params=params)
                names.extend(n["id"] for n in out.get("namespaces") or [])
                cursor = out.get("next_cursor")
                if not cursor:
                    break
        return [{"name": n, "schema": None, "fully_qualified": n} for n in sorted(names)]

    async def _schema(self, namespace: str) -> dict[str, Any]:
        return await self._request("GET", f"/v1/namespaces/{check_namespace(namespace)}/schema")

    async def describe_table(self, table: str, schema: str | None = None) -> SchemaResponse:
        """Attributes from the namespace schema; the vector as ``vector(<dims>, <type>)``."""
        ns = check_namespace(table)
        attrs = await self._schema(ns)
        meta = await self._request("GET", f"/v1/namespaces/{ns}/metadata")
        columns = [ColumnInfo(name="id", data_type="string", native_type="id", nullable=False,
                              primary_key=True)]
        for name, spec in attrs.items():
            if name == "id":
                continue
            spec = spec if isinstance(spec, dict) else {"type": spec}
            native = str(spec.get("type", ""))
            flags = [k for k in ("filterable",) if spec.get(k)]
            if spec.get("full_text_search"):
                flags.append("full-text (BM25)")
            if native.startswith("[") and "]" in native:
                dims, elem = native[1:].split("]", 1)
                native, data_type = f"vector({dims}, {elem})", "array"
                flags.append("vector: search with vector_search")
            elif native.startswith("[]"):
                data_type = "array"
            else:
                data_type = normalize_type(_TYPE_ALIASES.get(native, native))
            columns.append(ColumnInfo(name=name, data_type=data_type, native_type=native,
                                      description=", ".join(flags) or None))
        return SchemaResponse(name=ns, database_type="turbopuffer", columns=columns,
                              row_count=meta.get("approx_row_count"), table_type="NAMESPACE")

    # --- Query ---

    async def execute_query(self, *args: Any, **kwargs: Any) -> QueryResponse:
        """Legacy alias for :meth:`execute`."""
        return await self.execute(*args, **kwargs)

    async def execute(
        self, query: str | dict | list, max_rows: int = 1000,
        timeout_seconds: int | None = None, order_by: str | None = None,
        order_dir: str = "asc", offset: int = 0, cursor: str | None = None,
    ) -> QueryResponse:
        """Run one query (see :mod:`read_guard` for the accepted shape).

        ``order_by`` becomes ``rank_by: [<attr>, <dir>]`` on a query that has
        no ranking yet. ``offset`` is refused: turbopuffer pages by filtering
        past the last id, not by offset.
        """
        if isinstance(query, dict) and "embed_text" in query:
            raise ValueError(_EMBED_TEXT_MSG)
        request = validate_query(query)
        body = dict(request.body)
        direction = (order_dir or "asc").lower()
        if direction not in ("asc", "desc"):
            raise ValueError(f"unknown sort direction: {order_dir!r} (expected 'asc' or 'desc')")
        if offset:
            raise ValueError('turbopuffer has no offset paging; filter on "id" > <last id> instead')
        if order_by:
            if "rank_by" in body:
                raise ValueError("the query already has rank_by; order_by would replace it")
            body["rank_by"] = [order_by, direction]
        if "top_k" not in body and "limit" not in body:
            body["top_k"] = min(int(max_rows), MAX_TOP_K)
        start = time.perf_counter()
        resp = await self._request("POST", f"/v2/namespaces/{request.namespace}/query",
                                   validate_query({"namespace": request.namespace, **body}).body)
        elapsed = int((time.perf_counter() - start) * 1000)
        rank = body.get("rank_by") or []
        score_kind = "distance" if len(rank) > 1 and rank[1] in ("ANN", "kNN") else None
        drop = () if body.get("include_attributes") in (True, ["vector"]) else ("vector",)
        rows = aggregate_rows(resp) + document_rows(resp, score_kind=score_kind, drop=drop)
        top_k = int(body.get("top_k", body.get("limit", 0)) or 0)
        truncated = bool(top_k) and len(rows) >= top_k and "aggregate_by" not in body
        return QueryResponse(
            columns=columns_of(rows), rows=rows, row_count=len(rows), execution_time_ms=elapsed,
            database_type="turbopuffer",
            query=json.dumps({"namespace": request.namespace, **body}, default=str),
            query_type="vector_query" if score_kind else "search", truncated=truncated,
        )

    # --- Vector search ---

    async def vector_search(
        self, collection: str, vector: list[float], top_k: int = 10,
        filter: dict | None = None,
    ) -> QueryResponse:
        """``top_k`` nearest rows (ANN); rows carry ``_score`` = ``$dist``, a distance."""
        _validate_vector(vector)
        query: dict[str, Any] = {"namespace": collection,
                                 "rank_by": ["vector", "ANN", list(vector)],
                                 "top_k": min(int(top_k), MAX_TOP_K),
                                 "include_attributes": True}
        compiled = compile_filter(filter)
        if compiled:
            query["filters"] = compiled
        return await self.execute(query, max_rows=top_k)

    # --- Column profile ---

    async def analyze_column(
        self, table: str, column: str, where_clause: str | None = None,
        top_n: int = 10, schema: str | None = None,
    ) -> dict[str, Any]:
        """Profile one filterable attribute with grouped Count aggregates.

        ``where_clause`` is a JSON-encoded turbopuffer filter
        (``["<attr>", "Eq", <v>]``); ``schema`` is accepted for the shared
        protocol and ignored. Distinct counts cover up to ``MAX_TOP_K`` groups.
        """
        ns = check_namespace(table)
        if not isinstance(column, str) or not column or column in ("vector", "id"):
            raise ValueError(f"cannot profile attribute {column!r}")
        if top_n < 1 or top_n > 100:
            raise ValueError(f"top_n must be in [1, 100]; got {top_n}")
        attrs = await self._schema(ns)
        spec = attrs.get(column)
        if spec is None:
            raise ValueError(f"namespace {ns!r} has no attribute {column!r}")
        native = str(spec.get("type") if isinstance(spec, dict) else spec)
        base: list[Any] | None = None
        if where_clause:
            try:
                base = json.loads(where_clause)
            except json.JSONDecodeError as e:
                raise ValueError(f"where_clause must be a JSON turbopuffer filter: {e}") from e

        def _with(extra: list[Any] | None) -> dict[str, Any]:
            parts = [f for f in (base, extra) if f]
            if not parts:
                return {}
            return {"filters": parts[0] if len(parts) == 1 else ["And", parts]}

        total = (await self._query(ns, {"aggregate_by": {"count": ["Count"]}, **_with(None)})
                 ).get("aggregations", {}).get("count", 0)
        nulls = (await self._query(ns, {"aggregate_by": {"count": ["Count"]},
                                        **_with([column, "Eq", None])})
                 ).get("aggregations", {}).get("count", 0)
        groups = (await self._query(ns, {"aggregate_by": {"count": ["Count"]},
                                         "group_by": [column], "top_k": MAX_TOP_K,
                                         **_with([column, "NotEq", None])})
                  ).get("aggregation_groups") or []
        is_numeric = native in ("int", "uint", "float", "datetime")
        low = high = None
        if is_numeric and total - nulls:
            for direction in ("asc", "desc"):
                r = await self._query(ns, {"rank_by": [column, direction], "top_k": 1,
                                           "include_attributes": [column],
                                           **_with([column, "NotEq", None])})
                value = ((r.get("rows") or [{}])[0]).get(column)
                if direction == "asc":
                    low = value
                else:
                    high = value
        counts = sorted(((g.get(column), int(g.get("count") or 0)) for g in groups),
                        key=lambda kv: (-kv[1], str(kv[0])))
        distinct = len(counts)
        return {
            "row_count": int(total),
            "non_null_count": int(total) - int(nulls),
            "null_count": int(nulls),
            "null_rate": (nulls / total) if total else 0.0,
            "distinct_count": distinct,
            "distinct_count_capped": distinct >= MAX_TOP_K,
            "cardinality_ratio": (distinct / total) if total else 0.0,
            "min": low, "max": high, "mean": None, "stddev": None,
            "top_values": [{"value": v, "count": c} for v, c in counts[:top_n]] or None,
            "top_values_skipped_reason": None if counts else "attribute has zero distinct values",
            "inferred_type": "numeric" if native in ("int", "uint", "float") else (
                "datetime" if native == "datetime" else
                "boolean" if native == "bool" else "string"),
            "schema_type": native,
        }

    # --- Metadata ---

    async def get_version(self) -> str:
        """turbopuffer is a hosted API; reports the API generation used."""
        return "turbopuffer API v2"

    async def get_database_stats(self) -> DatabaseStats:
        """Namespace count and approximate row total."""
        names = [t["name"] for t in await self.list_tables()]
        rows = 0
        for n in names:
            meta = await self._request("GET", f"/v1/namespaces/{n}/metadata")
            rows += int(meta.get("approx_row_count") or 0)
        return DatabaseStats(database_name=self._base_url(), database_type="turbopuffer",
                             version=await self.get_version(), table_count=len(names),
                             extra={"approx_rows": rows})

    async def get_table_stats(self, table: str, schema: str | None = None) -> TableStats:
        """Approximate row count and logical size of one namespace."""
        ns = check_namespace(table)
        meta = await self._request("GET", f"/v1/namespaces/{ns}/metadata")
        return TableStats(name=ns, row_count=meta.get("approx_row_count"),
                          total_size_bytes=meta.get("approx_logical_bytes"),
                          extra={"created_at": meta.get("created_at")})

    async def count_rows(self, table: str, schema: str | None = None) -> int:
        """Exact row count via a ``Count`` aggregate."""
        out = await self._query(check_namespace(table), {"aggregate_by": {"count": ["Count"]}})
        return int((out.get("aggregations") or {}).get("count") or 0)

    async def sample(self, table: str, limit: int = 5) -> QueryResponse:
        """First ``limit`` rows by id."""
        return await self.execute({"namespace": check_namespace(table), "rank_by": ["id", "asc"],
                                   "top_k": int(limit), "include_attributes": True},
                                  max_rows=limit)


def _validate_vector(vector: Any) -> None:
    """Require a non-empty list of numbers (bool is refused before int)."""
    if not isinstance(vector, list) or not vector:
        raise ValueError("vector must be a non-empty list of numbers")
    for v in vector:
        if isinstance(v, bool) or not isinstance(v, (int, float)):
            raise ValueError(f"vector elements must be numbers, got {type(v).__name__}")
