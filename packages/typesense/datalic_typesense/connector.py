"""Typesense connector — read-only REST client with the datalic-db-core interface.

Typesense stores typed JSON documents in *collections* with a declared schema.
Mapping onto the universal ``DatabaseConnector`` contract:

- ``list_tables``    -> collection names (``GET /collections``)
- ``describe_table`` -> the declared schema: one column per field, typed, with
                        facet / sort / optional flags; ``float[]`` fields with
                        ``num_dim`` are vector columns
- ``execute``        -> one JSON search object, sent through ``/multi_search``
                        (vector queries are too long for a URL); facets and
                        groups become rows
- ``vector_search``  -> ``vector_query`` kNN with an optional ``filter_by``
- ``analyze_column`` -> facet counts and numeric facet stats

Every HTTP call passes :func:`read_guard.check_endpoint` first.
"""

from __future__ import annotations

import json
import logging
import time
from typing import Any

import httpx

from datalic_typesense.read_guard import validate_query as _read_only_guard
from datalic_db_core import (
    ColumnInfo,
    DatabaseStats,
    QueryResponse,
    SchemaResponse,
    TableStats,
    normalize_type,
)

from datalic_typesense.authoring import AUTHORING_GUIDANCE
from datalic_typesense.facets import columns_of, facet_rows, group_rows
from datalic_typesense.filters import compile_filter
from datalic_typesense.read_guard import (
    check_collection_name,
    check_endpoint,
    validate_params,
    validate_query,
)

logger = logging.getLogger(__name__)

#: Typesense caps one page at 250 hits.
MAX_PER_PAGE = 250

_EMBED_TEXT_MSG = (
    "query contains an unresolved 'embed_text' key. The driver never calls "
    "an embedding model — text-to-vector resolution happens above the driver."
)

# Typesense native types that db-core's normalizer does not know, mapped to a
# spelling it does. Typesense-only vocabulary, so it lives here.
_TYPE_ALIASES = {"geopoint": "array", "geopoint[]": "array", "auto": "unknown",
                 "string*": "string", "image": "binary"}


class TypesenseError(RuntimeError):
    """The server answered a request (or one search of a multi-search) with an error."""

    def __init__(self, status: int, message: str) -> None:
        super().__init__(f"Typesense {status}: {message}")
        self.status = status


class TypesenseConnector:
    """Read-only Typesense connector: search, facets, groups, vector search."""

    database_type = "typesense"
    #: This dialect's read guard, for db-core's ``enforce_read_only_native`` (the app and the SDK
    #: governance check query text with it before it reaches the connection).
    read_only_guard = staticmethod(_read_only_guard)
    authoring_guidance = AUTHORING_GUIDANCE
    # An object is a bare collection name — no database, no schema.
    OBJECT_REF_LEVELS = 1

    def __init__(
        self, config: dict[str, Any], *, transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self.config = config
        self._transport = transport
        self._client: httpx.AsyncClient | None = None

    # --- Connection ---

    def _base_url(self) -> str:
        url = self.config.get("url")
        if url:
            return str(url).rstrip("/")
        scheme = self.config.get("protocol", self.config.get("scheme", "http"))
        host = self.config.get("host", "localhost")
        port = self.config.get("port", 8108)
        path = str(self.config.get("path", "")).rstrip("/")
        return f"{scheme}://{host}:{port}{path}"

    async def connect(self) -> None:
        """Open the HTTP client and prove the server answers."""
        if self._client is not None:
            return
        headers = {"Content-Type": "application/json"}
        if self.config.get("api_key"):
            headers["X-TYPESENSE-API-KEY"] = str(self.config["api_key"])
        self._client = httpx.AsyncClient(
            base_url=self._base_url(), headers=headers,
            timeout=float(self.config.get("timeout", 60)),
            verify=self.config.get("verify_tls", True), transport=self._transport,
        )
        await self._request("GET", "/health")

    async def disconnect(self) -> None:
        """Close the HTTP client."""
        if self._client is not None:
            await self._client.aclose()
            self._client = None

    async def test_connection(self) -> bool:
        """True when ``/health`` answers ok."""
        try:
            await self.connect()
            return bool((await self._request("GET", "/health")).get("ok"))
        except Exception as e:
            logger.warning("[typesense.test_connection] failed: %s", e, exc_info=True)
            return False

    async def _request(
        self, method: str, path: str, body: Any = None, params: dict | None = None,
    ) -> Any:
        """Send one allowlisted request; return the decoded JSON body."""
        check_endpoint(method, path)
        if self._client is None:
            await self.connect()
        resp = await self._client.request(method, path, json=body, params=params)
        if resp.status_code >= 400:
            try:
                message = resp.json().get("message", resp.text)
            except ValueError:
                message = resp.text
            raise TypesenseError(resp.status_code, message)
        return resp.json() if resp.content else {}

    async def _search(self, collection: str, params: dict[str, Any]) -> dict[str, Any]:
        """One search through ``/multi_search``; per-search errors raise."""
        validate_params(params)
        payload = {"searches": [{"collection": collection, **params}]}
        out = await self._request("POST", "/multi_search", payload)
        result = (out.get("results") or [{}])[0]
        if "error" in result:
            raise TypesenseError(int(result.get("code", 400)), str(result["error"]))
        return result

    # --- Schema ---

    async def list_tables(self, schema: str | None = None) -> list[dict[str, Any]]:
        """Collection names; the configured ``collections`` list when the key cannot list."""
        try:
            names = [c["name"] for c in await self._request("GET", "/collections")]
        except TypesenseError as e:
            configured = self.config.get("collections")
            if e.status in (401, 403) and configured:
                logger.warning(
                    "[typesense.list_tables] key cannot list collections (%s); "
                    "using the configured list", e,
                )
                names = [check_collection_name(c) for c in configured]
            else:
                raise
        return [{"name": n, "schema": None, "fully_qualified": n} for n in sorted(names)]

    async def _collection(self, name: str) -> dict[str, Any]:
        return await self._request("GET", f"/collections/{check_collection_name(name)}")

    async def describe_table(self, table: str, schema: str | None = None) -> SchemaResponse:
        """The declared schema of a collection."""
        info = await self._collection(table)
        columns = [ColumnInfo(name="id", data_type="string", native_type="string",
                              nullable=False, primary_key=True)]
        for field in info.get("fields") or []:
            name = field.get("name")
            if name == "id":
                continue
            native = str(field.get("type", "auto"))
            flags = [flag for flag in ("facet", "sort", "index", "infix") if field.get(flag)]
            if field.get("num_dim"):
                native = f"vector({field['num_dim']}, {field.get('vec_dist', 'cosine')})"
                data_type = "array"
                flags.append("vector: search with vector_search")
            else:
                data_type = normalize_type(_TYPE_ALIASES.get(native, native))
            if field.get("embed"):
                flags.append("auto-embedded")
            columns.append(ColumnInfo(
                name=name, data_type=data_type, native_type=native,
                nullable=bool(field.get("optional", False)),
                description=", ".join(flags) or None,
            ))
        return SchemaResponse(
            name=info.get("name", table), database_type="typesense", columns=columns,
            row_count=info.get("num_documents"), table_type="COLLECTION",
        )

    # --- Query ---

    async def execute_query(self, *args: Any, **kwargs: Any) -> QueryResponse:
        """Legacy alias for :meth:`execute`."""
        return await self.execute(*args, **kwargs)

    async def execute(
        self, query: str | dict | list, max_rows: int = 1000,
        timeout_seconds: int | None = None, order_by: str | None = None,
        order_dir: str = "asc", offset: int = 0, cursor: str | None = None,
    ) -> QueryResponse:
        """Run one search (see :mod:`read_guard` for the accepted shape)."""
        if isinstance(query, dict) and "embed_text" in query:
            raise ValueError(_EMBED_TEXT_MSG)
        request = validate_query(query)
        params = dict(request.params)
        direction = (order_dir or "asc").lower()
        if direction not in ("asc", "desc"):
            raise ValueError(f"unknown sort direction: {order_dir!r} (expected 'asc' or 'desc')")
        if "per_page" not in params and "limit" not in params:
            params["per_page"] = min(int(max_rows), MAX_PER_PAGE)
        if order_by:
            params["sort_by"] = f"{order_by}:{direction}"
        if offset:
            params["offset"] = int(offset)
            params.setdefault("limit", params.pop("per_page", min(int(max_rows), MAX_PER_PAGE)))
            params.pop("page", None)

        start = time.perf_counter()
        result = await self._search(request.collection, params)
        elapsed = int((time.perf_counter() - start) * 1000)

        if "grouped_hits" in result:
            hits = group_rows(result, params.get("group_by", ""), _hit_row)
        else:
            hits = [_hit_row(h) for h in result.get("hits") or []]
        rows = facet_rows(result) + hits
        found = result.get("found")
        page_size = params.get("per_page", params.get("limit", MAX_PER_PAGE))
        first = int(params.get("offset", 0)) or (int(params.get("page", 1)) - 1) * int(page_size)
        truncated = (
            bool(page_size) and "grouped_hits" not in result and found is not None
            and first + len(hits) < int(found)
        )
        return QueryResponse(
            columns=columns_of(rows), rows=rows, row_count=len(rows),
            execution_time_ms=elapsed, database_type="typesense",
            query=json.dumps({"collection": request.collection, **params}, default=str),
            query_type="search", truncated=truncated, total_row_count=found,
        )

    # --- Vector search ---

    async def vector_search(
        self, collection: str, vector: list[float], top_k: int = 10,
        filter: dict | None = None,
    ) -> QueryResponse:
        """``top_k`` nearest documents to ``vector`` (``vector_query`` kNN)."""
        _validate_vector(vector)
        field = self.config.get("vector_field") or await self._single_vector_field(collection)
        values = ", ".join(repr(float(v)) for v in vector)
        query: dict[str, Any] = {
            "collection": collection, "q": "*",
            "vector_query": f"{field}:([{values}], k:{int(top_k)})",
            "per_page": min(int(top_k), MAX_PER_PAGE),
            "exclude_fields": field,
        }
        compiled = compile_filter(filter)
        if compiled:
            query["filter_by"] = compiled
        return await self.execute(query, max_rows=top_k)

    async def _single_vector_field(self, collection: str) -> str:
        info = await self._collection(collection)
        fields = [f["name"] for f in info.get("fields") or [] if f.get("num_dim")]
        if len(fields) == 1:
            return fields[0]
        if not fields:
            raise ValueError(f"collection {collection!r} has no vector field (float[] with num_dim)")
        raise ValueError(
            f"collection {collection!r} has several vector fields {sorted(fields)} — set "
            '"vector_field" in the connection config'
        )

    # --- Column profile ---

    async def analyze_column(
        self, table: str, column: str, where_clause: str | None = None,
        top_n: int = 10, schema: str | None = None,
    ) -> dict[str, Any]:
        """Profile one facet field from facet counts and numeric facet stats.

        ``where_clause`` is a ``filter_by`` expression; ``schema`` is accepted
        for the shared protocol and ignored. The field must be declared
        ``facet: true``. ``null_count`` is exact only when every distinct value
        fits in one facet response and the field is not an array; otherwise it
        is ``None`` and ``null_count_skipped_reason`` says why.
        """
        if top_n < 1 or top_n > 100:
            raise ValueError(f"top_n must be in [1, 100]; got {top_n}")
        info = await self._collection(table)
        field = next((f for f in info.get("fields") or [] if f.get("name") == column), None)
        if field is None:
            raise ValueError(f"collection {table!r} has no field {column!r}")
        if not field.get("facet"):
            raise ValueError(
                f"field {column!r} is not a facet field; Typesense only counts values "
                f"of fields declared facet: true"
            )
        cap = 1000
        params: dict[str, Any] = {"q": "*", "per_page": 0, "facet_by": column,
                                  "max_facet_values": cap}
        if where_clause:
            params["filter_by"] = where_clause
        result = await self._search(info["name"], params)
        row_count = int(result.get("found") or 0)
        facet = next((f for f in result.get("facet_counts") or []
                      if f.get("field_name") == column), {})
        counts = [(c.get("value"), int(c.get("count") or 0)) for c in facet.get("counts") or []]
        stats = facet.get("stats") or {}
        native = str(field.get("type", ""))
        is_array = native.endswith("[]")
        is_numeric = native.split("[")[0] in ("int32", "int64", "float")
        distinct = int(stats.get("total_values") or len(counts))
        complete = len(counts) < cap and not is_array
        null_count = max(row_count - sum(c for _, c in counts), 0) if complete else None
        top = sorted(counts, key=lambda kv: (-kv[1], str(kv[0])))[:top_n]
        return {
            "row_count": row_count,
            "non_null_count": (row_count - null_count) if null_count is not None else None,
            "null_count": null_count,
            "null_count_skipped_reason": None if complete else (
                "array field: a document can hold several values" if is_array
                else f"more than {cap} distinct values"
            ),
            "null_rate": (null_count / row_count) if (row_count and null_count is not None)
            else (0.0 if null_count is not None else None),
            "distinct_count": distinct,
            "cardinality_ratio": (distinct / row_count) if row_count else 0.0,
            "min": stats.get("min"),
            "max": stats.get("max"),
            "mean": stats.get("avg"),
            "stddev": None,
            "top_values": [{"value": v, "count": c} for v, c in top] or None,
            "top_values_skipped_reason": None if top else "field has zero distinct values",
            "inferred_type": "numeric" if is_numeric else (
                "boolean" if native.startswith("bool") else "string"),
            "schema_type": native,
        }

    # --- Metadata ---

    async def get_version(self) -> str:
        """``"Typesense <version>"`` from ``/debug``."""
        info = await self._request("GET", "/debug")
        return f"Typesense {info.get('version', 'unknown')}"

    async def get_database_stats(self) -> DatabaseStats:
        """Collection count and document total."""
        collections = await self._request("GET", "/collections")
        return DatabaseStats(
            database_name=self._base_url(), database_type="typesense",
            version=await self.get_version(), table_count=len(collections),
            extra={"documents": sum(int(c.get("num_documents") or 0) for c in collections)},
        )

    async def get_table_stats(self, table: str, schema: str | None = None) -> TableStats:
        """Document count of one collection."""
        info = await self._collection(table)
        return TableStats(name=info.get("name", table), row_count=info.get("num_documents"),
                          extra={"created_at": info.get("created_at")})

    async def count_rows(self, table: str, schema: str | None = None) -> int:
        """Exact document count (a zero-hit wildcard search, so a search key works)."""
        result = await self._search(check_collection_name(table), {"q": "*", "per_page": 0})
        return int(result.get("found") or 0)

    async def sample(self, table: str, limit: int = 5) -> QueryResponse:
        """First ``limit`` documents of a wildcard search."""
        return await self.execute({"collection": check_collection_name(table), "q": "*",
                                   "per_page": min(int(limit), MAX_PER_PAGE)}, max_rows=limit)


# --- Pure helpers ---------------------------------------------------------------


def _hit_row(hit: dict[str, Any]) -> dict[str, Any]:
    """One hit -> one row: the document plus its score.

    A vector hit's ``vector_distance`` becomes ``_score`` with
    ``score_kind = "distance"`` (lower is closer); a keyword hit keeps its
    ``text_match`` as ``_text_match``.
    """
    row = dict(hit.get("document") or {})
    if "vector_distance" in hit:
        row["_score"] = hit["vector_distance"]
        row["score_kind"] = "distance"
    elif "text_match" in hit:
        row["_text_match"] = hit["text_match"]
    return row


def _validate_vector(vector: Any) -> None:
    """Require a non-empty list of numbers (bool is refused before int)."""
    if not isinstance(vector, list) or not vector:
        raise ValueError("vector must be a non-empty list of numbers")
    for v in vector:
        if isinstance(v, bool) or not isinstance(v, (int, float)):
            raise ValueError(f"vector elements must be numbers, got {type(v).__name__}")
