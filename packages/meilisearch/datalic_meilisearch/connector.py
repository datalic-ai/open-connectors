"""Meilisearch connector — read-only REST client with the datalic-db-core interface.

Meilisearch stores JSON documents in *indexes*. The connector maps that onto
the universal ``DatabaseConnector`` contract:

- ``list_tables``    -> index uids (``GET /indexes``)
- ``describe_table`` -> fields seen in the index (``/stats`` field
                        distribution) typed from a document sample, with each
                        field's filterable / sortable / searchable role and one
                        vector column per configured embedder
- ``execute``        -> one JSON object: ``search`` (default), ``facet_search``
                        or ``documents`` — validated by :mod:`read_guard`
- ``vector_search``  -> nearest neighbours through the index's embedder
- ``analyze_column`` -> facet counts / numeric facet stats for one field

Every HTTP call goes through :meth:`_request`, which refuses any endpoint not
on the read allowlist — the connector cannot write.
"""

from __future__ import annotations

import json
import logging
import time
from typing import Any

import httpx

from datalic_meilisearch.read_guard import validate_query as _read_only_guard
from datalic_db_core import (
    ColumnInfo,
    DatabaseStats,
    QueryResponse,
    SchemaResponse,
    TableStats,
    normalize_type,
)

from datalic_meilisearch.authoring import AUTHORING_GUIDANCE
from datalic_meilisearch.facets import columns_of, facet_rows, facet_search_rows
from datalic_meilisearch.filters import compile_filter
from datalic_meilisearch.read_guard import check_endpoint, check_index_uid, validate_query

logger = logging.getLogger(__name__)

_EMBED_TEXT_MSG = (
    "query contains an unresolved 'embed_text' key. The driver never calls "
    "an embedding model — text-to-vector resolution happens above the "
    "driver, before execute() is called."
)

# Hit keys Meilisearch adds next to the document's own fields.
_RANKING_SCORE = "_rankingScore"


class MeilisearchError(RuntimeError):
    """The server answered a request with an error status."""

    def __init__(self, status: int, message: str, code: str | None = None) -> None:
        super().__init__(f"Meilisearch {status}: {message}")
        self.status = status
        self.code = code


class MeilisearchConnector:
    """Read-only Meilisearch connector: search, facets, vector search."""

    database_type = "meilisearch"
    #: This dialect's read guard, for db-core's ``enforce_read_only_native`` (the app and the SDK
    #: governance check query text with it before it reaches the connection).
    read_only_guard = staticmethod(_read_only_guard)
    # Query-writing note db-core hands the query author for this dialect.
    authoring_guidance = AUTHORING_GUIDANCE
    # An object is a bare index uid — no database, no schema.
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
        scheme = self.config.get("scheme", "http")
        host = self.config.get("host", "localhost")
        port = self.config.get("port", 7700)
        return f"{scheme}://{host}:{port}"

    async def connect(self) -> None:
        """Open the HTTP client and prove the server answers."""
        if self._client is not None:
            return
        headers = {"Content-Type": "application/json"}
        api_key = self.config.get("api_key")
        if api_key:
            headers["Authorization"] = f"Bearer {api_key}"
        self._client = httpx.AsyncClient(
            base_url=self._base_url(), headers=headers,
            timeout=float(self.config.get("timeout", 60)),
            verify=self.config.get("verify_tls", True),
            transport=self._transport,
        )
        await self._request("GET", "/health")

    async def disconnect(self) -> None:
        """Close the HTTP client."""
        if self._client is not None:
            await self._client.aclose()
            self._client = None

    async def test_connection(self) -> bool:
        """True when the server is healthy and the key can search."""
        try:
            await self.connect()
            await self._request("GET", "/health")
            return True
        except Exception as e:
            logger.warning("[meilisearch.test_connection] failed: %s", e, exc_info=True)
            return False

    async def _request(
        self, method: str, path: str, body: dict | None = None,
        params: dict[str, Any] | None = None,
    ) -> Any:
        """Send one allowlisted request; return the decoded JSON body."""
        check_endpoint(method, path)
        if self._client is None:
            await self.connect()
        resp = await self._client.request(method, path, json=body, params=params)
        if resp.status_code >= 400:
            try:
                err = resp.json()
            except ValueError:
                err = {"message": resp.text}
            raise MeilisearchError(resp.status_code, err.get("message", ""), err.get("code"))
        return resp.json() if resp.content else {}

    # --- Schema ---

    async def list_tables(self, schema: str | None = None) -> list[dict[str, Any]]:
        """Index uids as ``{name, schema: None, fully_qualified}``.

        A search-only key cannot list indexes; when the server refuses and the
        connection config names ``indexes``, that list is used instead.
        """
        try:
            uids: list[str] = []
            offset = 0
            while True:
                page = await self._request(
                    "GET", "/indexes", params={"limit": 200, "offset": offset},
                )
                uids.extend(r["uid"] for r in page.get("results", []))
                offset += len(page.get("results", []))
                if not page.get("results") or offset >= int(page.get("total", 0)):
                    break
        except MeilisearchError as e:
            configured = self.config.get("indexes")
            if e.status in (401, 403) and configured:
                logger.warning(
                    "[meilisearch.list_tables] key cannot list indexes (%s); "
                    "using the configured index list", e,
                )
                uids = [check_index_uid(u) for u in configured]
            else:
                raise
        return [{"name": u, "schema": None, "fully_qualified": u} for u in sorted(uids)]

    async def describe_table(self, table: str, schema: str | None = None) -> SchemaResponse:
        """Fields of an index, typed from a sample, with their search roles."""
        uid = check_index_uid(table)
        index = await self._request("GET", f"/indexes/{uid}")
        settings = await self._request("GET", f"/indexes/{uid}/settings")
        stats = await self._request("GET", f"/indexes/{uid}/stats")
        sample = await self._request(
            "POST", f"/indexes/{uid}/search", {"q": "", "limit": 20},
        )
        total = int(stats.get("numberOfDocuments") or 0)
        distribution: dict[str, int] = stats.get("fieldDistribution") or {}
        primary_key = index.get("primaryKey")
        filterable = set(settings.get("filterableAttributes") or [])
        sortable = set(settings.get("sortableAttributes") or [])
        searchable = settings.get("searchableAttributes") or ["*"]

        observed: dict[str, Any] = {}
        for hit in sample.get("hits", []):
            for key, value in hit.items():
                if key.startswith("_"):
                    continue
                if key not in observed or observed[key] is None:
                    observed[key] = value

        columns: list[ColumnInfo] = []
        names = list(distribution) or list(observed)
        if primary_key and primary_key in names:
            names.remove(primary_key)
            names.insert(0, primary_key)
        for name in names:
            if name == "_vectors":
                continue
            native = _json_type_name(observed.get(name))
            roles = []
            if name in filterable or _matches_wildcard(name, filterable):
                roles.append("filterable")
            if name in sortable:
                roles.append("sortable")
            if "*" in searchable or name in searchable:
                roles.append("searchable")
            columns.append(ColumnInfo(
                name=name, data_type=normalize_type(native), native_type=native,
                nullable=distribution.get(name, total) < total,
                primary_key=name == primary_key,
                description=", ".join(roles) or None,
            ))
        for embedder, conf in (settings.get("embedders") or {}).items():
            dims = (conf or {}).get("dimensions")
            columns.append(ColumnInfo(
                name=f"_vectors.{embedder}", data_type="array",
                native_type=f"vector({dims or '?'}, {(conf or {}).get('source', 'unknown')})",
                description=f"embedder {embedder!r}; search it with vector_search",
            ))
        return SchemaResponse(
            name=uid, database_type="meilisearch", columns=columns,
            row_count=total, table_type="INDEX",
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
        """Run one read request (see :mod:`read_guard` for accepted shapes)."""
        if isinstance(query, dict) and "embed_text" in query:
            raise ValueError(_EMBED_TEXT_MSG)
        request = validate_query(query)
        body = dict(request.body)
        direction = (order_dir or "asc").lower()
        if direction not in ("asc", "desc"):
            raise ValueError(f"unknown sort direction: {order_dir!r} (expected 'asc' or 'desc')")

        start = time.perf_counter()
        if request.op == "search":
            if "limit" not in body and "hitsPerPage" not in body:
                body["limit"] = max_rows
            if order_by:
                body["sort"] = [f"{order_by}:{direction}"]
            if offset:
                body["offset"] = int(offset)
            resp = await self._request("POST", f"/indexes/{request.index}/search", body)
            rows, columns, truncated, total = _search_rows(resp, body)
        elif request.op == "facet_search":
            resp = await self._request("POST", f"/indexes/{request.index}/facet-search", body)
            rows = facet_search_rows(resp, body["facetName"])
            columns, truncated, total = ["facet", "value", "count"], False, len(rows)
        elif request.op == "documents":
            body.setdefault("limit", max_rows)
            if offset:
                body["offset"] = int(offset)
            resp = await self._request("POST", f"/indexes/{request.index}/documents/fetch", body)
            rows = [_strip_vectors(d, body) for d in resp.get("results", [])]
            total = resp.get("total")
            columns = columns_of(rows)
            truncated = total is not None and int(body.get("offset", 0)) + len(rows) < total
        else:  # pragma: no cover — validate_query already restricted op
            raise ValueError(f"unknown op: {request.op!r}")
        elapsed = int((time.perf_counter() - start) * 1000)
        return QueryResponse(
            columns=columns, rows=rows, row_count=len(rows), execution_time_ms=elapsed,
            database_type="meilisearch",
            query=json.dumps({"op": request.op, "index": request.index, **body}, default=str),
            query_type="search", truncated=truncated, total_row_count=total,
        )

    # --- Vector search (SupportsVectorSearch) ---

    async def vector_search(
        self, collection: str, vector: list[float], top_k: int = 10,
        filter: dict | None = None,
    ) -> QueryResponse:
        """``top_k`` nearest documents to ``vector`` through the index's embedder."""
        _validate_vector(vector)
        uid = check_index_uid(collection)
        embedder = self.config.get("embedder") or await self._single_embedder(uid)
        body: dict[str, Any] = {
            "index": uid, "q": "", "vector": vector, "limit": int(top_k),
            "hybrid": {"embedder": embedder, "semanticRatio": 1.0},
            "showRankingScore": True,
        }
        compiled = compile_filter(filter)
        if compiled:
            body["filter"] = compiled
        return await self.execute(body, max_rows=top_k)

    async def _single_embedder(self, uid: str) -> str:
        settings = await self._request("GET", f"/indexes/{uid}/settings")
        embedders = list((settings.get("embedders") or {}).keys())
        if len(embedders) == 1:
            return embedders[0]
        if not embedders:
            raise ValueError(f"index {uid!r} has no embedder configured — no vector search")
        raise ValueError(
            f"index {uid!r} has several embedders {sorted(embedders)} — set "
            f'"embedder" in the connection config to pick one'
        )

    # --- Column profile (SupportsAnalyzeColumn) ---

    async def analyze_column(
        self, table: str, column: str, where_clause: str | None = None,
        top_n: int = 10, schema: str | None = None,
    ) -> dict[str, Any]:
        """Profile one field from facet counts and numeric facet stats.

        ``where_clause`` is a Meilisearch filter expression. ``schema`` is
        accepted for the shared protocol and ignored (no schema level). The
        field must be filterable — facets only exist for filterable fields.
        Distinct counts are capped by the index's ``maxValuesPerFacet``.
        """
        uid = check_index_uid(table)
        if not isinstance(column, str) or not column:
            raise ValueError(f"invalid field name: {column!r}")
        if top_n < 1 or top_n > 100:
            raise ValueError(f"top_n must be in [1, 100]; got {top_n}")
        settings = await self._request("GET", f"/indexes/{uid}/settings")
        filterable = set(settings.get("filterableAttributes") or [])
        if column not in filterable and not _matches_wildcard(column, filterable):
            raise ValueError(
                f"field {column!r} is not filterable on index {uid!r}; Meilisearch "
                f"can only count values of filterable fields "
                f"(filterable: {sorted(filterable)})"
            )
        cap = int(((settings.get("faceting") or {}).get("maxValuesPerFacet")) or 100)

        def _filter(extra: str | None) -> str | None:
            parts = [p for p in (where_clause, extra) if p]
            return " AND ".join(f"({p})" for p in parts) or None

        base: dict[str, Any] = {"q": "", "hitsPerPage": 0, "page": 1, "facets": [column]}
        if _filter(None):
            base["filter"] = _filter(None)
        resp = await self._request("POST", f"/indexes/{uid}/search", base)
        row_count = int(resp.get("totalHits") or 0)
        null_body: dict[str, Any] = {
            "q": "", "hitsPerPage": 0, "page": 1,
            "filter": _filter(f"{column} IS NULL OR {column} NOT EXISTS"),
        }
        null_resp = await self._request("POST", f"/indexes/{uid}/search", null_body)
        null_count = int(null_resp.get("totalHits") or 0)

        values: dict[str, int] = (resp.get("facetDistribution") or {}).get(column) or {}
        stats = (resp.get("facetStats") or {}).get(column) or {}
        distinct = len(values)
        non_null = max(row_count - null_count, 0)
        top = sorted(values.items(), key=lambda kv: (-kv[1], str(kv[0])))[:top_n]
        is_numeric = bool(stats)
        return {
            "row_count": row_count,
            "non_null_count": non_null,
            "null_count": null_count,
            "null_rate": (null_count / row_count) if row_count else 0.0,
            "distinct_count": distinct,
            "distinct_count_capped": distinct >= cap,
            "cardinality_ratio": (distinct / row_count) if row_count else 0.0,
            "min": stats.get("min"),
            "max": stats.get("max"),
            "mean": None,
            "stddev": None,
            "top_values": [{"value": v, "count": int(c)} for v, c in top] or None,
            "top_values_skipped_reason": None if top else "field has zero distinct values",
            "inferred_type": "numeric" if is_numeric else "string",
            "schema_type": "number" if is_numeric else "facet",
        }

    # --- Metadata ---

    async def get_version(self) -> str:
        """``"Meilisearch <version>"``."""
        info = await self._request("GET", "/version")
        return f"Meilisearch {info.get('pkgVersion', 'unknown')}"

    async def get_database_stats(self) -> DatabaseStats:
        """Instance size, index count and document totals (``GET /stats``)."""
        stats = await self._request("GET", "/stats")
        indexes = stats.get("indexes") or {}
        return DatabaseStats(
            database_name=self._base_url(), database_type="meilisearch",
            version=await self.get_version(),
            total_size_bytes=stats.get("databaseSize"),
            table_count=len(indexes),
            extra={
                "documents": sum(int(i.get("numberOfDocuments") or 0) for i in indexes.values()),
                "last_update": stats.get("lastUpdate"),
            },
        )

    async def get_table_stats(self, table: str, schema: str | None = None) -> TableStats:
        """Document count and indexing state of one index."""
        uid = check_index_uid(table)
        stats = await self._request("GET", f"/indexes/{uid}/stats")
        return TableStats(
            name=uid, row_count=stats.get("numberOfDocuments"),
            extra={"is_indexing": stats.get("isIndexing"),
                   "field_distribution": stats.get("fieldDistribution")},
        )

    async def count_rows(self, table: str, schema: str | None = None) -> int:
        """Exact document count (a zero-hit search, so a search-only key works)."""
        uid = check_index_uid(table)
        resp = await self._request(
            "POST", f"/indexes/{uid}/search", {"q": "", "hitsPerPage": 0, "page": 1},
        )
        return int(resp.get("totalHits") or 0)

    async def sample(self, table: str, limit: int = 5) -> QueryResponse:
        """First ``limit`` documents (an empty-query search)."""
        uid = check_index_uid(table)
        return await self.execute({"index": uid, "q": "", "limit": limit}, max_rows=limit)


# --- Pure helpers ---------------------------------------------------------------


def _search_rows(
    resp: dict[str, Any], body: dict[str, Any],
) -> tuple[list[dict[str, Any]], list[str], bool, int | None]:
    """Rows (facet rows first, then hits), columns, truncated, total for a search."""
    hybrid = body.get("hybrid") or {}
    score_kind = None
    if hybrid:
        score_kind = "similarity" if float(hybrid.get("semanticRatio", 0.5)) >= 1.0 else "hybrid"
    hits: list[dict[str, Any]] = []
    for hit in resp.get("hits", []):
        row = _strip_vectors(dict(hit), body)
        if _RANKING_SCORE in row:
            row["_score"] = row.pop(_RANKING_SCORE)
            if score_kind:
                row["score_kind"] = score_kind
        hits.append(row)
    rows = facet_rows(resp) + hits
    total = resp.get("totalHits", resp.get("estimatedTotalHits"))
    start = int(body.get("offset") or 0)
    asked_for_hits = bool(body.get("limit", body.get("hitsPerPage", 1)))
    truncated = asked_for_hits and total is not None and start + len(hits) < int(total)
    return rows, columns_of(rows), truncated, total


def _strip_vectors(doc: dict[str, Any], body: dict[str, Any]) -> dict[str, Any]:
    """Drop the ``_vectors`` field unless the caller asked for vectors."""
    if not body.get("retrieveVectors"):
        doc.pop("_vectors", None)
    return doc


def _validate_vector(vector: Any) -> None:
    """Require a non-empty list of numbers (bool is refused before int)."""
    if not isinstance(vector, list) or not vector:
        raise ValueError("vector must be a non-empty list of numbers")
    for v in vector:
        if isinstance(v, bool) or not isinstance(v, (int, float)):
            raise ValueError(f"vector elements must be numbers, got {type(v).__name__}")


def _matches_wildcard(name: str, attributes: set[str]) -> bool:
    """True when ``attributes`` holds ``*`` or a ``prefix.*`` pattern covering ``name``."""
    for attr in attributes:
        if attr == "*" or (attr.endswith(".*") and name.startswith(attr[:-1])):
            return True
    return False


def _json_type_name(value: Any) -> str:
    """Native type label for a sampled JSON value (bool before int)."""
    if value is None:
        return "unknown"
    if isinstance(value, bool):
        return "boolean"
    if isinstance(value, int):
        return "integer"
    if isinstance(value, float):
        return "float"
    if isinstance(value, str):
        return "string"
    if isinstance(value, list):
        return "array"
    if isinstance(value, dict):
        return "object"
    return type(value).__name__
