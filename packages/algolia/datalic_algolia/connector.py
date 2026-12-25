"""Algolia connector — read-only REST client with the datalic-db-core interface.

Algolia stores JSON *records* in *indices*. Mapping onto the universal
``DatabaseConnector`` contract:

- ``list_tables``    -> index names (``GET /1/indexes``; the configured
                        ``indexes`` list when the key may not list)
- ``describe_table`` -> attributes seen in a record sample, typed, marked
                        searchable / facetable from the index settings when the
                        key may read them
- ``execute``        -> one JSON object: ``search`` (default), ``browse``
                        (cursor paging) or ``facet_search``; facets become rows
- ``analyze_column`` -> facet counts and numeric facet stats for one attribute

There is no ``vector_search``: Algolia's NeuralSearch embeds the query text on
Algolia's side and has no raw-vector query, so the typed vector port is not
implemented rather than faked.

Requests go to the read-only DSN host (``<app>-dsn.algolia.net``) and every
HTTP call passes :func:`read_guard.check_endpoint` first. Every search is sent
with ``analytics: false`` and ``clickAnalytics: false`` so Datalic's reads do
not show up in the customer's search analytics.
"""

from __future__ import annotations

import json
import logging
import time
from typing import Any
from urllib.parse import quote

import httpx

from datalic_db_core import (
    COLUMN_ROLE_FACETABLE,
    COLUMN_ROLE_FILTERABLE,
    COLUMN_ROLE_SEARCHABLE,
    COLUMN_ROLES,
    ColumnInfo,
    DatabaseStats,
    QueryResponse,
    SchemaResponse,
    TableStats,
    normalize_type,
)

from datalic_algolia.authoring import AUTHORING_GUIDANCE
from datalic_algolia.facets import columns_of, facet_hit_rows, facet_rows
from datalic_algolia.read_guard import (
    check_endpoint,
    check_index_name,
    validate_params,
    validate_query,
)

logger = logging.getLogger(__name__)

#: Algolia caps one search page at 1000 hits.
MAX_HITS_PER_PAGE = 1000
#: How many values of one facet a search returns unless ``maxValuesPerFacet`` says otherwise.
DEFAULT_MAX_VALUES_PER_FACET = 100

# Response decorations dropped from rows unless highlighting was asked for.
_DECORATIONS = ("_highlightResult", "_snippetResult")

_NO_ANALYTICS = {"analytics": False, "clickAnalytics": False}


class AlgoliaError(RuntimeError):
    """The API answered with an error status."""

    def __init__(self, status: int, message: str) -> None:
        super().__init__(f"Algolia {status}: {message}")
        self.status = status


class AlgoliaConnector:
    """Read-only Algolia connector: search, browse, facets."""

    database_type = "algolia"
    authoring_guidance = AUTHORING_GUIDANCE
    # An object is a bare index name — no database, no schema.
    OBJECT_REF_LEVELS = 1

    def __init__(
        self, config: dict[str, Any], *, transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self.config = config
        self._transport = transport
        self._client: httpx.AsyncClient | None = None

    # --- Connection ---

    def _base_url(self) -> str:
        if self.config.get("host"):
            return str(self.config["host"]).rstrip("/")
        app_id = self.config.get("app_id")
        if not app_id:
            raise ValueError("Algolia connection needs app_id")
        return f"https://{app_id}-dsn.algolia.net"

    async def connect(self) -> None:
        """Open the HTTP client and prove the key can search."""
        if self._client is not None:
            return
        headers = {
            "X-Algolia-Application-Id": str(self.config.get("app_id", "")),
            "X-Algolia-API-Key": str(self.config.get("api_key", "")),
            "Content-Type": "application/json",
        }
        self._client = httpx.AsyncClient(
            base_url=self._base_url(), headers=headers,
            timeout=float(self.config.get("timeout", 30)), transport=self._transport,
        )
        indexes = self.config.get("indexes") or []
        if indexes:
            await self._query(check_index_name(indexes[0]), {"query": "", "hitsPerPage": 0})
        else:
            await self._request("GET", "/1/indexes")

    async def disconnect(self) -> None:
        """Close the HTTP client."""
        if self._client is not None:
            await self._client.aclose()
            self._client = None

    async def test_connection(self) -> bool:
        """True when the key can reach the application."""
        try:
            await self.connect()
            return True
        except Exception as e:
            logger.warning("[algolia.test_connection] failed: %s", e, exc_info=True)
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
                message = resp.json().get("message", resp.text)
            except ValueError:
                message = resp.text
            raise AlgoliaError(resp.status_code, message)
        return resp.json() if resp.content else {}

    @staticmethod
    def _path(index: str, *rest: str) -> str:
        return "/".join(["/1/indexes", quote(index, safe=""), *rest])

    async def _query(self, index: str, params: dict[str, Any]) -> dict[str, Any]:
        validate_params(params)
        return await self._request("POST", self._path(index, "query"),
                                   {**params, **_NO_ANALYTICS})

    # --- Schema ---

    async def list_tables(self, schema: str | None = None) -> list[dict[str, Any]]:
        """Index names; the configured ``indexes`` list when the key lacks listIndexes."""
        configured = self.config.get("indexes")
        try:
            names: list[str] = []
            page = 0
            while True:
                out = await self._request("GET", "/1/indexes", params={"page": page})
                names.extend(i["name"] for i in out.get("items") or [])
                page += 1
                if page >= int(out.get("nbPages") or 1):
                    break
        except AlgoliaError as e:
            if e.status in (401, 403) and configured:
                logger.warning(
                    "[algolia.list_tables] key cannot list indices (%s); using the configured list", e,
                )
                names = [check_index_name(n) for n in configured]
            else:
                raise
        return [{"name": n, "schema": None, "fully_qualified": n} for n in sorted(names)]

    async def _settings(self, index: str) -> dict[str, Any] | None:
        """Index settings, or None when the key lacks the settings ACL."""
        try:
            return await self._request("GET", self._path(index, "settings"))
        except AlgoliaError as e:
            if e.status in (401, 403):
                logger.warning("[algolia.settings] key cannot read settings of %r: %s", index, e)
                return None
            raise

    async def describe_table(self, table: str, schema: str | None = None) -> SchemaResponse:
        """Attributes seen in a 50-record sample, typed, with search roles from settings."""
        index = check_index_name(table)
        sample = await self._query(index, {"query": "", "hitsPerPage": 50})
        settings = await self._settings(index)
        observed: dict[str, Any] = {}
        present: dict[str, int] = {}
        hits = sample.get("hits") or []
        for hit in hits:
            for key, value in hit.items():
                if key.startswith("_"):
                    continue
                present[key] = present.get(key, 0) + 1
                if observed.get(key) is None:
                    observed[key] = value
        natives = {name: _json_type_name(value) for name, value in observed.items()}
        roles = search_roles(settings, natives) if settings is not None else None
        # An attribute the settings declare but the sample did not show is still
        # one a query can filter, facet or search on: list it.
        for name in (roles or {}):
            natives.setdefault(name, "unknown")
        columns = [ColumnInfo(name="objectID", data_type="string", native_type="string",
                              nullable=False, primary_key=True,
                              roles=[COLUMN_ROLE_FILTERABLE] if roles is not None else None)]
        for name, native in natives.items():
            if name == "objectID":
                continue
            own = (roles or {}).get(name, []) if roles is not None else None
            columns.append(ColumnInfo(
                name=name, data_type=normalize_type(native), native_type=native,
                nullable=present.get(name, 0) < len(hits), description=", ".join(own or []) or None,
                roles=own,
            ))
        return SchemaResponse(name=index, database_type="algolia", columns=columns,
                              row_count=sample.get("nbHits"), table_type="INDEX")

    # --- Query ---

    async def execute_query(self, *args: Any, **kwargs: Any) -> QueryResponse:
        """Legacy alias for :meth:`execute`."""
        return await self.execute(*args, **kwargs)

    async def execute(
        self, query: str | dict | list, max_rows: int = 1000,
        timeout_seconds: int | None = None, order_by: str | None = None,
        order_dir: str = "asc", offset: int = 0, cursor: str | None = None,
    ) -> QueryResponse:
        """Run one read request (see :mod:`read_guard`).

        ``order_by`` is refused: Algolia sorts through replica indices, not at
        query time — query the replica index instead.
        """
        request = validate_query(query)
        if order_by:
            raise ValueError(
                "Algolia cannot sort at query time; sorting comes from a replica index "
                "configured with that ranking — query the replica by name"
            )
        params = dict(request.params)
        start = time.perf_counter()
        next_cursor = None
        if request.op == "search":
            if "hitsPerPage" not in params and "length" not in params:
                params["hitsPerPage"] = min(int(max_rows), MAX_HITS_PER_PAGE)
            if offset:
                params["offset"] = int(offset)
                params["length"] = params.pop("hitsPerPage", min(int(max_rows), MAX_HITS_PER_PAGE))
            resp = await self._query(request.index, params)
            hits = [_hit_row(h, params) for h in resp.get("hits") or []]
            rows = facet_rows(resp) + hits
            total = resp.get("nbHits")
            page_size = params.get("hitsPerPage", params.get("length", 0))
            first = int(params.get("offset", 0)) or int(params.get("page", 0)) * int(page_size or 0)
            truncated = bool(page_size) and total is not None and first + len(hits) < int(total)
            asked = [f for f in (params.get("facets") or []) if f != "*"]
            if asked and not resp.get("facets") and int(total or 0) > 0:
                # Algolia answers a facet the index does not declare with nothing at
                # all; said here, the author can pick an attribute that is facetable.
                raise ValueError(
                    f"no facet counts came back for {', '.join(map(str, asked))}: Algolia counts only "
                    f"the attributes index {request.index!r} declares for faceting (see each "
                    "attribute's roles in the schema)"
                )
            if not page_size and not asked:
                # A count-only search ("hitsPerPage": 0, no facets) answers in
                # nbHits alone; as a row it is a result like any other.
                rows = [{"count": total}]
            if not _exhaustive(resp, "nbHits") or not _exhaustive(resp, "facetsCount") or \
                    _facet_values_capped(resp, params):
                # An approximate hit count, approximate facet counts, or a facet
                # whose values stopped at maxValuesPerFacet: not the whole answer.
                truncated = True
        elif request.op == "browse":
            if cursor is not None:
                params["cursor"] = cursor
            params.setdefault("hitsPerPage", min(int(max_rows), MAX_HITS_PER_PAGE))
            resp = await self._request("POST", self._path(request.index, "browse"),
                                       {**params, **_NO_ANALYTICS})
            rows = [_hit_row(h, params) for h in resp.get("hits") or []]
            total = resp.get("nbHits")
            next_cursor = resp.get("cursor")
            truncated = next_cursor is not None
        elif request.op == "facet_search":
            facet = params.pop("facetName")
            resp = await self._request(
                "POST", self._path(request.index, "facets", quote(facet, safe=""), "query"),
                {**params, **_NO_ANALYTICS},
            )
            rows = facet_hit_rows(resp, facet)
            total, truncated = len(rows), False
        else:  # pragma: no cover — validate_query restricted op
            raise ValueError(f"unknown op: {request.op!r}")
        elapsed = int((time.perf_counter() - start) * 1000)
        return QueryResponse(
            columns=columns_of(rows), rows=rows, row_count=len(rows),
            execution_time_ms=elapsed, database_type="algolia",
            query=json.dumps({"op": request.op, "index": request.index, **params}, default=str),
            query_type="search", truncated=truncated, total_row_count=total,
            next_cursor=next_cursor,
        )

    # --- Column profile ---

    async def analyze_column(
        self, table: str, column: str, where_clause: str | None = None,
        top_n: int = 10, schema: str | None = None,
    ) -> dict[str, Any]:
        """Profile one facetable attribute from facet counts and numeric facet stats.

        ``where_clause`` is an Algolia ``filters`` expression; ``schema`` is
        accepted for the shared protocol and ignored. ``null_count`` is
        ``None``: Algolia cannot filter on a missing attribute.
        """
        index = check_index_name(table)
        check_index_name(column)
        if top_n < 1 or top_n > 100:
            raise ValueError(f"top_n must be in [1, 100]; got {top_n}")
        cap = 1000
        params: dict[str, Any] = {"query": "", "hitsPerPage": 0, "facets": [column],
                                  "maxValuesPerFacet": cap}
        if where_clause:
            params["filters"] = where_clause
        resp = await self._query(index, params)
        facets = resp.get("facets") or {}
        if column not in facets:
            raise ValueError(
                f"attribute {column!r} is not facetable on index {index!r}; Algolia only "
                f"counts values of attributes listed in attributesForFaceting"
            )
        row_count = int(resp.get("nbHits") or 0)
        values = facets[column] or {}
        stats = (resp.get("facets_stats") or {}).get(column) or {}
        distinct = len(values)
        top = sorted(values.items(), key=lambda kv: (-kv[1], str(kv[0])))[:top_n]
        return {
            "row_count": row_count,
            "non_null_count": None,
            "null_count": None,
            "null_count_skipped_reason": "Algolia cannot filter on a missing attribute",
            "null_rate": None,
            "distinct_count": distinct,
            "distinct_count_capped": distinct >= cap,
            "cardinality_ratio": (distinct / row_count) if row_count else 0.0,
            "min": stats.get("min"),
            "max": stats.get("max"),
            "mean": stats.get("avg"),
            "stddev": None,
            "top_values": [{"value": v, "count": int(c)} for v, c in top] or None,
            "top_values_skipped_reason": None if top else "attribute has zero distinct values",
            "inferred_type": "numeric" if stats else "string",
            "schema_type": "facet",
        }

    # --- Metadata ---

    async def get_version(self) -> str:
        """Algolia is a hosted API with no server version; reports the API version."""
        return "Algolia Search API v1"

    async def get_database_stats(self) -> DatabaseStats:
        """Index count and record total (needs the listIndexes ACL)."""
        out = await self._request("GET", "/1/indexes")
        items = out.get("items") or []
        return DatabaseStats(
            database_name=str(self.config.get("app_id", "")), database_type="algolia",
            version=await self.get_version(), table_count=len(items),
            total_size_bytes=sum(int(i.get("dataSize") or 0) for i in items) or None,
            extra={"records": sum(int(i.get("entries") or 0) for i in items)},
        )

    async def get_table_stats(self, table: str, schema: str | None = None) -> TableStats:
        """Record count of one index (an empty-query search)."""
        return TableStats(name=check_index_name(table), row_count=await self.count_rows(table))

    async def count_rows(self, table: str, schema: str | None = None) -> int:
        """Record count from an empty-query, zero-hit search."""
        resp = await self._query(check_index_name(table), {"query": "", "hitsPerPage": 0})
        return int(resp.get("nbHits") or 0)

    async def read_rows(
        self, table: str, limit: int, offset: int = 0,
        order_by: str | None = None, order_dir: str = "asc",
    ) -> QueryResponse:
        """One grid page: an empty-query search with ``offset`` / ``length``.

        Rows come in the index's ranking order. Algolia serves only the first
        ``paginationLimitedTo`` hits (1000 by default) this way; deeper pages
        come back empty — page further with op ``browse``. Sorting is refused
        (Algolia sorts through replica indices).
        """
        if isinstance(limit, bool) or not isinstance(limit, int) or limit < 1:
            raise ValueError(f"'limit' must be a positive integer, got {limit!r}")
        if isinstance(offset, bool) or not isinstance(offset, int) or offset < 0:
            raise ValueError(f"'offset' must be a non-negative integer, got {offset!r}")
        return await self.execute({"index": check_index_name(table), "query": ""},
                                  max_rows=min(limit, MAX_HITS_PER_PAGE),
                                  order_by=order_by, offset=offset)

    async def sample(self, table: str, limit: int = 5) -> QueryResponse:
        """First ``limit`` records of an empty-query search."""
        return await self.execute({"index": check_index_name(table), "query": "",
                                   "hitsPerPage": int(limit)}, max_rows=limit)


# --- Pure helpers ---------------------------------------------------------------


def _hit_row(hit: dict[str, Any], params: dict[str, Any]) -> dict[str, Any]:
    """One hit -> one row, without highlight/snippet decorations unless requested."""
    row = dict(hit)
    if not params.get("attributesToHighlight"):
        row.pop("_highlightResult", None)
    if not params.get("attributesToSnippet"):
        row.pop("_snippetResult", None)
    return row


def _exhaustive(resp: dict[str, Any], what: str) -> bool:
    """False when Algolia says a count is approximate (``exhaustive.<what>`` / ``exhaustive<What>``)."""
    flag = (resp.get("exhaustive") or {}).get(what)
    if flag is None:
        flag = resp.get(f"exhaustive{what[0].upper()}{what[1:]}")
    return flag is not False


def _facet_values_capped(resp: dict[str, Any], params: dict[str, Any]) -> bool:
    """Whether some facet returned as many values as one facet may (more may exist)."""
    cap = int(params.get("maxValuesPerFacet") or DEFAULT_MAX_VALUES_PER_FACET)
    return any(len(values or {}) >= cap for values in (resp.get("facets") or {}).values())


def _strip_modifier(attribute: str) -> str:
    """``searchable(brand)`` / ``unordered(name)`` / ``afterDistinct(searchable(x))`` -> the bare name."""
    attribute = attribute.strip()
    while "(" in attribute and attribute.endswith(")"):
        attribute = attribute[attribute.index("(") + 1:-1].strip()
    return attribute


def search_roles(settings: dict[str, Any], natives: dict[str, str]) -> dict[str, list[str]]:
    """Each attribute's query roles (db-core ``COLUMN_ROLES``) from an index's settings.

    * ``attributesForFaceting`` — filterable and facetable (counted per value);
      ``filterOnly(x)`` is filterable only.
    * ``searchableAttributes`` — searchable; an entry may join several
      attributes with commas (same priority). Unset, Algolia searches every
      attribute, so every text attribute is searchable.
    * numeric attributes — filterable with numeric comparisons, all of them by
      default, or only those ``numericAttributesForFiltering`` lists.

    ``natives`` maps the sampled attributes to their JSON type names.
    """
    roles: dict[str, set[str]] = {}

    def add(name: str, *what: str) -> None:
        if name:
            roles.setdefault(name, set()).update(what)

    for entry in settings.get("attributesForFaceting") or []:
        name = _strip_modifier(entry)
        if entry.strip().lower().startswith("filteronly("):
            add(name, COLUMN_ROLE_FILTERABLE)
        else:
            add(name, COLUMN_ROLE_FILTERABLE, COLUMN_ROLE_FACETABLE)
    declared = settings.get("searchableAttributes")
    if declared:
        for entry in declared:
            for part in str(entry).split(","):
                add(_strip_modifier(part), COLUMN_ROLE_SEARCHABLE)
    else:
        for name, native in natives.items():
            if native in ("string", "array"):
                add(name, COLUMN_ROLE_SEARCHABLE)
    numeric = settings.get("numericAttributesForFiltering")
    allowed = {_strip_modifier(a) for a in numeric} if numeric else None
    for name, native in natives.items():
        if native in ("integer", "float") and (allowed is None or name in allowed):
            add(name, COLUMN_ROLE_FILTERABLE)
    return {name: [r for r in COLUMN_ROLES if r in got] for name, got in roles.items()}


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
