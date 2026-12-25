"""Read-only allowlist for Meilisearch requests.

A Meilisearch connection in Datalic is read-only. The connector talks to the
server over its REST API, so "read-only" has two layers, both fail-closed
(anything not on a list is refused, never guessed at):

1. **Endpoints.** :func:`check_endpoint` is called for every HTTP request the
   connector itself makes. Only the read endpoints below pass — document
   writes (``/indexes/<uid>/documents`` POST/PUT/DELETE), index creation and
   deletion, settings updates, key management, dumps, snapshots, swaps and
   task cancellation are not on the list, so the connector cannot send them
   even if a bug tried to.
2. **The query the model writes.** :func:`validate_query` accepts one JSON
   object naming an ``op`` (``search`` — the default — ``facet_search`` or
   ``documents``), an ``index``, and that op's parameters. Every top-level
   key must be a known read parameter of that op. A key that names a write
   (``documents`` *as a payload*, ``settings``, ``delete`` ...) or anything
   unknown is refused. The index uid must be a plain uid — it is placed in a
   URL path, so ``../keys`` style traversal would otherwise reach another
   endpoint.

Meilisearch filter expressions are a read-only predicate language, so their
text is not parsed here; the server rejects malformed ones.
"""

from __future__ import annotations

import json
import logging
import re
from dataclasses import dataclass
from typing import Any

from datalic_db_core.read_only import READ_ONLY_ERROR_MSG, ReadOnlyViolationError

logger = logging.getLogger(__name__)

#: Index uids Meilisearch accepts: alphanumerics, hyphen and underscore.
_UID_RE = re.compile(r"^[A-Za-z0-9_-]{1,400}$")

#: (method, path regex) pairs the connector may call. Everything else is refused.
_READ_ENDPOINTS: tuple[tuple[str, re.Pattern[str]], ...] = tuple(
    (method, re.compile(pattern))
    for method, pattern in (
        ("GET", r"^/health$"),
        ("GET", r"^/version$"),
        ("GET", r"^/stats$"),
        ("GET", r"^/indexes$"),
        ("GET", r"^/indexes/[A-Za-z0-9_-]+$"),
        ("GET", r"^/indexes/[A-Za-z0-9_-]+/settings$"),
        ("GET", r"^/indexes/[A-Za-z0-9_-]+/stats$"),
        ("POST", r"^/indexes/[A-Za-z0-9_-]+/search$"),
        ("POST", r"^/indexes/[A-Za-z0-9_-]+/facet-search$"),
        ("POST", r"^/indexes/[A-Za-z0-9_-]+/documents/fetch$"),
    )
)

#: Search parameters of ``POST /indexes/<uid>/search``.
SEARCH_PARAMS = frozenset({
    "q", "offset", "limit", "hitsPerPage", "page", "filter", "facets",
    "distinct", "attributesToRetrieve", "attributesToCrop", "cropLength",
    "cropMarker", "attributesToHighlight", "highlightPreTag",
    "highlightPostTag", "showMatchesPosition", "sort", "matchingStrategy",
    "showRankingScore", "showRankingScoreDetails", "rankingScoreThreshold",
    "attributesToSearchOn", "hybrid", "vector", "retrieveVectors", "locales",
})

#: Parameters of ``POST /indexes/<uid>/facet-search``.
FACET_SEARCH_PARAMS = frozenset({
    "facetName", "facetQuery", "q", "filter", "matchingStrategy",
    "attributesToSearchOn", "exhaustiveFacetCount", "hybrid", "vector",
    "locales",
})

#: Parameters of ``POST /indexes/<uid>/documents/fetch``.
DOCUMENTS_PARAMS = frozenset({
    "offset", "limit", "fields", "filter", "retrieveVectors", "ids", "sort",
})

#: Keys allowed inside ``hybrid``.
_HYBRID_KEYS = frozenset({"embedder", "semanticRatio"})

OPS: dict[str, frozenset[str]] = {
    "search": SEARCH_PARAMS,
    "facet_search": FACET_SEARCH_PARAMS,
    "documents": DOCUMENTS_PARAMS,
}

#: Names of Meilisearch write / admin operations, so a refusal can say why
#: (read-only) instead of "unknown op".
WRITE_OPS = frozenset({
    "add_documents", "update_documents", "delete_documents", "delete_document",
    "delete_all_documents", "create_index", "update_index", "delete_index",
    "swap_indexes", "update_settings", "reset_settings", "create_key",
    "update_key", "delete_key", "create_dump", "create_snapshot",
    "cancel_tasks", "delete_tasks", "edit_documents_by_function",
})


@dataclass(frozen=True)
class MeiliRequest:
    """A query that passed the guard: which op, which index, which body."""

    op: str
    index: str
    body: dict[str, Any]


def _refuse(reason: str) -> ReadOnlyViolationError:
    logger.warning("[meilisearch.read_guard] refused: %s", reason)
    return ReadOnlyViolationError(f"{READ_ONLY_ERROR_MSG} ({reason})")


def check_index_uid(uid: Any) -> str:
    """Return ``uid`` if it is a plain Meilisearch index uid, else raise ValueError."""
    if not isinstance(uid, str) or not _UID_RE.match(uid):
        raise ValueError(
            f"invalid Meilisearch index uid: {uid!r} (letters, digits, '-' and '_' only)"
        )
    return uid


def check_endpoint(method: str, path: str) -> None:
    """Refuse any HTTP call that is not one of the read endpoints."""
    m = (method or "").upper()
    for allowed_method, pattern in _READ_ENDPOINTS:
        if m == allowed_method and pattern.match(path or ""):
            return
    raise _refuse(f"{m} {path} is not a read endpoint")


def validate_query(query: Any) -> MeiliRequest:
    """Validate the model-written query object; return the request to send.

    Accepts a dict or a JSON string encoding one. Raises
    ``ReadOnlyViolationError`` for anything that could write and
    ``ValueError`` for a malformed request.
    """
    if isinstance(query, str):
        try:
            query = json.loads(query)
        except json.JSONDecodeError as e:
            raise ValueError(f"Meilisearch query must be one JSON object: {e}") from e
    if not isinstance(query, dict):
        raise ValueError(
            "Meilisearch query must be one JSON object like "
            '{"index": "<index>", "q": "<text>"}'
        )
    body = dict(query)
    op = body.pop("op", "search")
    if not isinstance(op, str):
        raise ValueError(f"op must be a string, got {type(op).__name__}")
    if op in WRITE_OPS:
        raise _refuse(f"operation {op!r} writes")
    if op not in OPS:
        raise ValueError(f"unknown op: {op!r} (expected one of {sorted(OPS)})")
    index = body.pop("index", body.pop("indexUid", None))
    if index is None:
        raise ValueError(
            'Meilisearch query must name its index: {"index": "<index>", ...}'
        )
    check_index_uid(index)

    allowed = OPS[op]
    unknown = sorted(k for k in body if k not in allowed)
    if unknown:
        raise _refuse(
            f"parameters {unknown} are not read parameters of {op!r} "
            f"(allowed: {sorted(allowed)})"
        )
    hybrid = body.get("hybrid")
    if hybrid is not None:
        if not isinstance(hybrid, dict):
            raise ValueError('"hybrid" must be an object {"embedder": ..., "semanticRatio": ...}')
        extra = sorted(set(hybrid) - _HYBRID_KEYS)
        if extra:
            raise _refuse(f"hybrid keys {extra} are not allowed")
    if op == "facet_search" and not body.get("facetName"):
        raise ValueError('facet_search requires "facetName"')
    return MeiliRequest(op=op, index=index, body=body)


__all__ = [
    "DOCUMENTS_PARAMS",
    "FACET_SEARCH_PARAMS",
    "MeiliRequest",
    "OPS",
    "SEARCH_PARAMS",
    "WRITE_OPS",
    "check_endpoint",
    "check_index_uid",
    "validate_query",
]
