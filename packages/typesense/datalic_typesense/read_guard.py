"""Read-only allowlist for Typesense requests.

A Typesense connection in Datalic is read-only. Two fail-closed layers
(anything not on a list is refused, never guessed at):

1. **Endpoints.** :func:`check_endpoint` runs before every HTTP request the
   connector makes. Only health, version (``/debug``), collection listing /
   info and search (``/multi_search``, ``/collections/<c>/documents/search``)
   pass. Document import / upsert / update / delete, collection create /
   alter / drop, aliases, synonyms, overrides, presets, stopwords, keys,
   analytics rules, conversation models and snapshots are not on the list.
2. **The query the model writes.** :func:`validate_query` accepts one JSON
   object: a ``collection`` plus Typesense search parameters. Every key must
   be a known read-only search parameter. Refused even though they are
   search parameters:

   * ``conversation`` / ``conversation_model_id`` / ``conversation_id`` —
     conversational search stores the exchange in a history collection (a
     write) and calls an LLM;
   * ``voice_query`` — sends audio to a transcription model;
   * ``preset`` — runs parameters stored on the server, which this guard
     cannot see and therefore cannot vouch for;
   * ``x-typesense-api-key`` — swaps the connection's key per request.

   The collection name goes into a URL path, so it must be a plain name.

Filter / sort / facet expressions are a read-only predicate language and are
not parsed here; the server rejects malformed ones.
"""

from __future__ import annotations

import json
import logging
import re
from dataclasses import dataclass
from typing import Any

from datalic_db_core.read_only import READ_ONLY_ERROR_MSG, ReadOnlyViolationError

logger = logging.getLogger(__name__)

_NAME_RE = re.compile(r"^[A-Za-z0-9_][A-Za-z0-9_.-]{0,254}$")

_READ_ENDPOINTS: tuple[tuple[str, re.Pattern[str]], ...] = tuple(
    (m, re.compile(p)) for m, p in (
        ("GET", r"^/health$"),
        ("GET", r"^/debug$"),
        ("GET", r"^/collections$"),
        ("GET", r"^/collections/[A-Za-z0-9_][A-Za-z0-9_.-]*$"),
        ("GET", r"^/collections/[A-Za-z0-9_][A-Za-z0-9_.-]*/documents/search$"),
        ("POST", r"^/multi_search$"),
    )
)

#: Typesense search parameters that only read.
SEARCH_PARAMS = frozenset({
    "q", "query_by", "query_by_weights", "text_match_type", "prefix", "infix",
    "max_extra_prefix", "max_extra_suffix", "filter_by", "sort_by", "facet_by",
    "max_facet_values", "facet_query", "facet_query_num_typos", "facet_strategy",
    "facet_sample_percent", "facet_sample_threshold", "facet_return_parent",
    "num_typos", "page", "per_page", "limit", "offset", "group_by", "group_limit",
    "group_missing_values", "include_fields", "exclude_fields", "highlight_fields",
    "highlight_full_fields", "highlight_affix_num_tokens", "highlight_start_tag",
    "highlight_end_tag", "enable_highlight_v1", "snippet_threshold",
    "drop_tokens_threshold", "drop_tokens_mode", "typo_tokens_threshold",
    "pinned_hits", "hidden_hits", "enable_overrides", "override_tags",
    "enable_synonyms", "synonym_prefix", "synonym_num_typos", "pre_segmented_query",
    "prioritize_exact_match", "prioritize_token_position",
    "prioritize_num_matching_fields", "exhaustive_search", "search_cutoff_ms",
    "use_cache", "cache_ttl", "min_len_1typo", "min_len_2typo", "vector_query",
    "split_join_tokens", "enable_typos_for_numerical_tokens",
    "enable_typos_for_alpha_numerical_tokens", "filter_curated_hits", "stopwords",
    "validate_field_names", "max_candidates", "rerank_hybrid_matches",
    "enable_lazy_filter", "remote_embedding_timeout_ms",
    "remote_embedding_num_tries",
})

#: Search parameters that are refused even though the search API accepts them.
REFUSED_PARAMS: dict[str, str] = {
    "conversation": "conversational search writes the exchange to a history collection",
    "conversation_model_id": "conversational search writes the exchange to a history collection",
    "conversation_id": "conversational search writes the exchange to a history collection",
    "conversation_stream": "conversational search writes the exchange to a history collection",
    "voice_query": "voice queries are sent to a transcription model",
    "preset": "a stored preset's parameters cannot be checked",
    "x-typesense-api-key": "a per-request key would replace the connection's key",
}

#: Named write / admin operations, so a refusal says "read-only".
WRITE_OPS = frozenset({
    "import", "upsert", "create", "update", "emplace", "delete",
    "delete_documents", "update_documents", "create_collection",
    "update_collection", "drop_collection", "delete_collection", "upsert_alias",
    "delete_alias", "upsert_synonym", "delete_synonym", "upsert_override",
    "delete_override", "create_key", "delete_key", "upsert_preset",
    "delete_preset", "snapshot", "compact", "upsert_stopwords",
})


@dataclass(frozen=True)
class TypesenseRequest:
    """A query that passed the guard."""

    collection: str
    params: dict[str, Any]


def _refuse(reason: str) -> ReadOnlyViolationError:
    logger.warning("[typesense.read_guard] refused: %s", reason)
    return ReadOnlyViolationError(f"{READ_ONLY_ERROR_MSG} ({reason})")


def check_collection_name(name: Any) -> str:
    """Return ``name`` if it is a plain collection name, else raise ValueError."""
    if not isinstance(name, str) or not _NAME_RE.match(name) or ".." in name:
        raise ValueError(f"invalid Typesense collection name: {name!r}")
    return name


def check_endpoint(method: str, path: str) -> None:
    """Refuse any HTTP call that is not one of the read endpoints."""
    m = (method or "").upper()
    if ".." not in (path or ""):
        for allowed_method, pattern in _READ_ENDPOINTS:
            if m == allowed_method and pattern.match(path or ""):
                return
    raise _refuse(f"{m} {path} is not a read endpoint")


def validate_params(params: dict[str, Any]) -> None:
    """Refuse any search parameter that is not a plain read parameter."""
    for key in params:
        if key in REFUSED_PARAMS:
            raise _refuse(f"parameter {key!r} is refused: {REFUSED_PARAMS[key]}")
        if key not in SEARCH_PARAMS:
            raise _refuse(f"parameter {key!r} is not a read-only search parameter")
    for key, value in params.items():
        if isinstance(value, (dict, list)) and key not in ("pinned_hits", "hidden_hits"):
            raise ValueError(f"search parameter {key!r} must be a string, number or bool")


def validate_query(query: Any) -> TypesenseRequest:
    """Validate the model-written query object; return the search to send."""
    if isinstance(query, str):
        try:
            query = json.loads(query)
        except json.JSONDecodeError as e:
            raise ValueError(f"Typesense query must be one JSON object: {e}") from e
    if not isinstance(query, dict):
        raise ValueError(
            'Typesense query must be one JSON object like {"collection": "<c>", "q": "*"}'
        )
    params = dict(query)
    op = params.pop("op", "search")
    if op in WRITE_OPS:
        raise _refuse(f"operation {op!r} writes")
    if op != "search":
        raise ValueError(f"unknown op: {op!r} (expected 'search')")
    collection = params.pop("collection", None)
    if collection is None:
        raise ValueError('Typesense query must name its collection: {"collection": "<c>", ...}')
    check_collection_name(collection)
    validate_params(params)
    return TypesenseRequest(collection=collection, params=params)


__all__ = [
    "REFUSED_PARAMS",
    "SEARCH_PARAMS",
    "TypesenseRequest",
    "WRITE_OPS",
    "check_collection_name",
    "check_endpoint",
    "validate_params",
    "validate_query",
]
