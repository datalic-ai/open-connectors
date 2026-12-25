"""Read-only allowlist for Algolia requests.

An Algolia connection in Datalic is read-only. Two fail-closed layers:

1. **Endpoints.** :func:`check_endpoint` runs before every HTTP request the
   connector makes. Only index listing, settings reads, search
   (``/query``), browse and facet-value search pass. Saving / partially
   updating / deleting objects, ``batch``, ``deleteByQuery``, ``clear``,
   settings / synonyms / rules writes, copy / move operations, keys and logs
   are not on the list.
2. **The query the model writes.** :func:`validate_query` accepts one JSON
   object: an ``op`` (``search`` default, ``browse``, ``facet_search``), an
   ``index``, and that op's parameters. Every key must be a known query-time
   search parameter. ``analytics`` / ``clickAnalytics`` may only be ``false``
   — a Datalic read must not add searches to the customer's analytics. The
   index name goes into a URL path, so it must be a plain name.

Filter strings are a read-only predicate language and are not parsed here.
"""

from __future__ import annotations

import json
import logging
import re
from dataclasses import dataclass
from typing import Any

from datalic_db_core.read_only import READ_ONLY_ERROR_MSG, ReadOnlyViolationError

logger = logging.getLogger(__name__)

_NAME_RE = re.compile(r"^[A-Za-z0-9_][A-Za-z0-9_.:-]{0,254}$")
_SEG = r"[A-Za-z0-9_][A-Za-z0-9_.:%-]*"

_READ_ENDPOINTS: tuple[tuple[str, re.Pattern[str]], ...] = tuple(
    (m, re.compile(p)) for m, p in (
        ("GET", r"^/1/indexes$"),
        ("GET", rf"^/1/indexes/{_SEG}/settings$"),
        ("POST", rf"^/1/indexes/{_SEG}/query$"),
        ("POST", rf"^/1/indexes/{_SEG}/browse$"),
        ("POST", rf"^/1/indexes/{_SEG}/facets/{_SEG}/query$"),
    )
)

#: Query-time search parameters (none of them changes data or settings).
SEARCH_PARAMS = frozenset({
    "query", "similarQuery", "filters", "facetFilters", "optionalFilters",
    "numericFilters", "tagFilters", "sumOrFiltersScores",
    "restrictSearchableAttributes", "facets", "facetingAfterDistinct", "page",
    "offset", "length", "hitsPerPage", "aroundLatLng", "aroundLatLngViaIP",
    "aroundRadius", "aroundPrecision", "minimumAroundRadius", "insideBoundingBox",
    "insidePolygon", "naturalLanguages", "ruleContexts", "personalizationImpact",
    "userToken", "getRankingInfo", "explain", "synonyms", "clickAnalytics",
    "analytics", "analyticsTags", "percentileComputation", "enableABTest",
    "attributesToRetrieve", "attributesToHighlight", "attributesToSnippet",
    "highlightPreTag", "highlightPostTag", "snippetEllipsisText",
    "restrictHighlightAndSnippetArrays", "minWordSizefor1Typo",
    "minWordSizefor2Typos", "typoTolerance", "allowTyposOnNumericTokens",
    "disableTypoToleranceOnAttributes", "ignorePlurals", "removeStopWords",
    "queryLanguages", "decompoundQuery", "enableRules", "enablePersonalization",
    "queryType", "removeWordsIfNoResults", "advancedSyntax", "optionalWords",
    "disableExactOnAttributes", "exactOnSingleWordQuery", "alternativesAsExact",
    "advancedSyntaxFeatures", "distinct", "replaceSynonymsInHighlight",
    "minProximity", "responseFields", "maxFacetHits", "maxValuesPerFacet",
    "sortFacetValuesBy", "attributeCriteriaComputedByMinProximity",
    "enableReRanking", "reRankingApplyFilter", "mode", "semanticSearch",
})

BROWSE_PARAMS = SEARCH_PARAMS | {"cursor"}
FACET_SEARCH_PARAMS = SEARCH_PARAMS | {"facetName", "facetQuery"}

OPS: dict[str, frozenset[str]] = {
    "search": SEARCH_PARAMS,
    "browse": frozenset(BROWSE_PARAMS),
    "facet_search": frozenset(FACET_SEARCH_PARAMS),
}

#: Parameters that may only be ``false`` on a read-only connection.
_FALSE_ONLY = ("analytics", "clickAnalytics", "enableABTest", "enablePersonalization")

WRITE_OPS = frozenset({
    "saveObject", "saveObjects", "addObject", "partialUpdateObject",
    "partialUpdateObjects", "deleteObject", "deleteObjects", "deleteBy",
    "deleteByQuery", "clearObjects", "batch", "multipleBatch", "setSettings",
    "saveSynonym", "saveSynonyms", "deleteSynonym", "clearSynonyms", "saveRule",
    "saveRules", "deleteRule", "clearRules", "copyIndex", "moveIndex",
    "operationIndex", "deleteIndex", "addApiKey", "updateApiKey", "deleteApiKey",
    "replaceAllObjects",
})


@dataclass(frozen=True)
class AlgoliaRequest:
    """A query that passed the guard."""

    op: str
    index: str
    params: dict[str, Any]


def _refuse(reason: str) -> ReadOnlyViolationError:
    logger.warning("[algolia.read_guard] refused: %s", reason)
    return ReadOnlyViolationError(f"{READ_ONLY_ERROR_MSG} ({reason})")


def check_index_name(name: Any) -> str:
    """Return ``name`` if it is a plain index name, else raise ValueError."""
    if not isinstance(name, str) or not _NAME_RE.match(name) or ".." in name:
        raise ValueError(f"invalid Algolia index name: {name!r}")
    return name


def check_endpoint(method: str, path: str) -> None:
    """Refuse any HTTP call that is not one of the read endpoints."""
    m = (method or "").upper()
    if ".." not in (path or "") and "%2e%2e" not in (path or "").lower():
        for allowed_method, pattern in _READ_ENDPOINTS:
            if m == allowed_method and pattern.match(path or ""):
                return
    raise _refuse(f"{m} {path} is not a read endpoint")


def validate_params(params: dict[str, Any], allowed: frozenset[str] = SEARCH_PARAMS) -> None:
    """Refuse unknown parameters and analytics switched on."""
    unknown = sorted(k for k in params if k not in allowed)
    if unknown:
        raise _refuse(f"parameters {unknown} are not read-only search parameters")
    for key in _FALSE_ONLY:
        if params.get(key) not in (None, False):
            raise _refuse(f"{key!r} may only be false on a read-only connection")


def validate_query(query: Any) -> AlgoliaRequest:
    """Validate the model-written query object; return the request to send."""
    if isinstance(query, str):
        try:
            query = json.loads(query)
        except json.JSONDecodeError as e:
            raise ValueError(f"Algolia query must be one JSON object: {e}") from e
    if not isinstance(query, dict):
        raise ValueError('Algolia query must be one JSON object like {"index": "<i>", "query": ""}')
    params = dict(query)
    op = params.pop("op", "search")
    if not isinstance(op, str):
        raise ValueError(f"op must be a string, got {type(op).__name__}")
    if op in WRITE_OPS:
        raise _refuse(f"operation {op!r} writes")
    if op not in OPS:
        raise ValueError(f"unknown op: {op!r} (expected one of {sorted(OPS)})")
    index = params.pop("index", params.pop("indexName", None))
    if index is None:
        raise ValueError('Algolia query must name its index: {"index": "<index>", ...}')
    check_index_name(index)
    validate_params(params, OPS[op])
    if op == "facet_search":
        check_index_name(params.get("facetName"))
    return AlgoliaRequest(op=op, index=index, params=params)


__all__ = [
    "AlgoliaRequest",
    "OPS",
    "SEARCH_PARAMS",
    "WRITE_OPS",
    "check_endpoint",
    "check_index_name",
    "validate_params",
    "validate_query",
]
