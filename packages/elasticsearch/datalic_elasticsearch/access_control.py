"""Connection Access Control for Elasticsearch.

This module implements the Elasticsearch-specific Connection Access
Control pieces:

* :func:`enforce_read_only` — pre-flight static analysis on the
  Elasticsearch request payload that refuses every destructive REST
  surface when the connection is ``read_only``. Always-blocked admin
  endpoints (security / cluster settings / snapshots) are blocked
  regardless of mode.
* :func:`is_system_index` — predicate matching the system-index
  prefixes Datalic must filter out of the wizard's index picker so the
  user never sees Kibana / Fleet / Watcher / monitoring storage.
* :func:`classify_index_object` — turn a single index / alias / data
  stream into an ``IntrospectedObject``-shaped dict.

Why a dedicated module?

* Pure-function surface — the functions take JSON-shaped arguments,
  not an Elasticsearch client, so unit tests can pin every branch
  without mocking ``AsyncElasticsearch``.
* Vocabulary co-location — every constant Datalic compares against
  (system-index prefixes, blocked REST endpoints, mutating Painless
  ``ctx.*`` writes) lives in one file so a future refactor cannot
  silently drop a branch.

Covers the destructive surface, read-side leak surfaces (aliases,
data streams), write bypass (Painless / pipelines / watcher / ML),
admin DDL (security, cluster settings, snapshots) and the
introspection contract.
"""

from __future__ import annotations

import json
import logging
import re
from typing import Any, Iterable

from datalic_db_core.read_only import READ_ONLY_ERROR_MSG, ReadOnlyViolationError

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# System indices — never advertised in the wizard / introspection.
#
# Elasticsearch ships several "managed" index families that hold platform
# state: Kibana saved objects, security users / roles, Fleet / agent
# inventory, async-search results, monitoring rollups, the .tasks queue,
# and Watcher's own watch-index. None of them carry user-analyzable data;
# advertising them in the introspection list would mislead the user about
# what Datalic can actually answer questions on.
#
# Match by prefix on the leading dot — ES system indices are conventionally
# dot-prefixed. The list is a frozenset of explicit prefixes so a
# refactor/rename here is trivially auditable.
# ---------------------------------------------------------------------------

_SYSTEM_INDEX_PREFIXES: tuple[str, ...] = (
    ".kibana",       # Saved objects, dashboards, index patterns
    ".security",     # Users / roles / API keys
    ".fleet",        # Fleet / agent management
    ".async-search", # Async-search result storage
    ".monitoring",   # Stack monitoring rollups
    ".tasks",        # Long-running task queue
    ".watcher",      # Watcher (alerting) state
    ".watches",      # Watcher watch definitions
    ".triggered_watches",
    ".ml-",          # ML jobs, datafeeds, anomaly results
    ".transform",    # Transforms framework
    ".enrich-",      # Enrich policies
    ".geoip_databases",
    ".apm-",         # APM agent config
    ".ds-",          # Data-stream backing indices (the ds itself is fine; backings are managed)
    ".reporting-",   # Kibana reporting
    ".logs-",        # Logs framework managed
    ".metrics-",     # Metrics framework managed
    ".profiling-",   # Universal Profiling
    ".slm-",         # SLM (snapshot lifecycle) state
    ".elastic-",     # Misc managed
    ".internal.",    # 8.x internal indices
    ".deprecation-", # Deprecation logs
)


def is_system_index(name: str) -> bool:
    """Return True iff ``name`` is an ES-managed system index.

    Matches on prefix because ES uses time-rolled patterns
    (dated ``.monitoring-*``, ``.ml-anomalies-*``, etc.) —
    a fixed set would miss every dated suffix.
    """
    if not name or not name.startswith("."):
        return False
    for prefix in _SYSTEM_INDEX_PREFIXES:
        if name.startswith(prefix):
            return True
    return False


# ---------------------------------------------------------------------------
# Destructive REST endpoints.
#
# Elasticsearch's write surface is shaped as ``METHOD /path``, not as a
# query keyword. The DSL body is the *read* surface (search, aggs); the
# *write* surface lives in the path and method. The blocklist below maps
# each path *substring* to the methods that mutate state when used at it.
#
# Why substrings, not exact paths?
#   The same logical operation has multiple variants:
#     POST /<index>/_delete_by_query
#     POST /_all/_delete_by_query
#     POST /logs-*/_delete_by_query
#   All three hit the same write surface — substring match is the
#   correct shape. The agent can't slip past the gate by templating the
#   index name.
#
# Three categories, distinguished only by intent:
#   - WRITE  — blocked when ``access_mode == read_only``.
#   - ADMIN  — always blocked (security / cluster / snapshot).
#   - SCRIPT — blocked when ``access_mode == read_only`` AND the body
#              contains mutating Painless (best-effort detection on
#              ``ctx.*`` writes).
# ---------------------------------------------------------------------------

# Substring → set of methods that mutate at that surface.
_DESTRUCTIVE_WRITE_ENDPOINTS: dict[str, frozenset[str]] = {
    # Bulk / single-document mutation surfaces.
    "_delete_by_query": frozenset({"POST", "PUT"}),
    "_update_by_query": frozenset({"POST", "PUT"}),
    "_update":          frozenset({"POST", "PUT"}),
    "_bulk":            frozenset({"POST", "PUT"}),
    "_create":          frozenset({"POST", "PUT"}),
    "_reindex":         frozenset({"POST", "PUT"}),
    # Ingest pipeline DDL (managing pipelines = mutating cluster state).
    "_ingest/pipeline": frozenset({"PUT", "DELETE"}),
    # Watcher rules.
    "_watcher/watch":   frozenset({"PUT", "DELETE", "POST"}),
    # ML jobs.
    "_ml/anomaly_detectors": frozenset({"PUT", "POST", "DELETE"}),
    "_ml/datafeeds":         frozenset({"PUT", "POST", "DELETE"}),
    # Index lifecycle management.
    "_close":           frozenset({"POST", "PUT"}),
    "_open":            frozenset({"POST", "PUT"}),
    "_aliases":         frozenset({"POST", "PUT"}),  # POST mutates aliases
    "_alias":           frozenset({"PUT", "DELETE", "POST"}),
    "_rollover":        frozenset({"POST", "PUT"}),
    "_shrink":          frozenset({"POST", "PUT"}),
    "_split":           frozenset({"POST", "PUT"}),
    "_clone":           frozenset({"POST", "PUT"}),
    "_freeze":          frozenset({"POST", "PUT"}),
    "_unfreeze":        frozenset({"POST", "PUT"}),
    "_forcemerge":      frozenset({"POST", "PUT"}),
    "_flush":           frozenset({"POST", "PUT"}),
    "_refresh":         frozenset({"POST", "PUT"}),
    # Data streams.
    "_data_stream":     frozenset({"PUT", "DELETE", "POST"}),
}

# Always-blocked admin surfaces — never advertised regardless
# of mode. Each entry maps substring → "any method" (frozenset({"*"}))
# meaning "block every method", or a specific set when only mutations
# are blocked.
_ADMIN_ALWAYS_BLOCKED: dict[str, frozenset[str]] = {
    # Security: users / roles / API keys — even reads expose the auth model.
    "_security/":         frozenset({"*"}),
    "_xpack/security/":   frozenset({"*"}),
    # Cluster settings — mutating cluster config.
    "_cluster/settings":  frozenset({"PUT", "POST"}),
    # Snapshot / restore — admin DDL with persistence implications.
    "_snapshot":          frozenset({"PUT", "POST", "DELETE"}),
    "_restore":           frozenset({"PUT", "POST"}),
    # SLM (snapshot lifecycle) policies.
    "_slm/":              frozenset({"PUT", "POST", "DELETE"}),
    # Voting-config changes / shutdown / reroute.
    "_cluster/voting_config_exclusions": frozenset({"*"}),
    "_cluster/reroute":   frozenset({"POST", "PUT"}),
    "_nodes/shutdown":    frozenset({"*"}),
    # License / X-Pack mutation.
    "_license":           frozenset({"PUT", "POST", "DELETE"}),
    # Token/API-key issuance.
    "_security/api_key":  frozenset({"*"}),
}


# Index-level DDL: ``PUT /<index>`` and ``DELETE /<index>``.
# These are detected by shape (top-level path with no leading underscore
# segment), not by substring — checked separately in :func:`_check_index_ddl`.
_INDEX_DDL_METHODS: frozenset[str] = frozenset({"PUT", "DELETE"})


# ---------------------------------------------------------------------------
# Painless mutation detection.
#
# Painless scripts inside ``script`` queries (e.g., ``script_score``,
# ``script`` filters, ``script_fields``) can mutate the ``ctx`` object
# inside ``_update`` / ``_update_by_query`` payloads:
#   "script": { "source": "ctx._source.foo = 'bar'" }
#   "script": { "source": "ctx.op = 'delete'" }
#   "script": { "source": "ctx._source.tags.add(params.tag)" }
#
# We block any script source that writes to ``ctx`` — ``ctx.x =``,
# ``ctx['x'] =``, ``ctx._source.x =``, or invokes a method that
# implies mutation (``.add(``, ``.remove(``, ``.put(``). The check is
# explicitly "best effort": a determined attacker can obfuscate
# the script. The Datalic floor is the agent gate; the DB-side role is
# the ceiling.
# ---------------------------------------------------------------------------

# Matches: ctx.foo =  /  ctx._source.foo =  /  ctx['foo'] =
# (assignment to anything reachable through ``ctx``).
_PAINLESS_CTX_ASSIGNMENT = re.compile(
    r"\bctx(?:\s*\.\s*[A-Za-z_][\w]*|\s*\[\s*['\"][^'\"]+['\"]\s*\])"
    r"(?:\s*\.\s*[A-Za-z_][\w]*|\s*\[\s*['\"][^'\"]+['\"]\s*\])*"
    r"\s*="
)
# Matches: ctx._source.tags.add(...) and friends. Conservative — any
# mutation-shaped method on ``ctx`` reachable graph.
_PAINLESS_CTX_MUTATION_METHOD = re.compile(
    r"\bctx[\w\[\].'\"\s]*\.(?:add|remove|removeIf|put|putAll|clear|set|push)\s*\("
)


def _is_painless_mutation(source: str) -> bool:
    """Return True iff a Painless script source writes to ``ctx``.

    Detection is best-effort:
    * ``ctx.x = …`` / ``ctx._source.x = …`` / ``ctx['x'] = …``
    * ``ctx.op = 'delete' | 'index' | 'noop'``
    * ``ctx._source.list.add(...)`` / ``.remove(...)`` / ``.put(...)``
    """
    if not source:
        return False
    if _PAINLESS_CTX_ASSIGNMENT.search(source):
        return True
    if _PAINLESS_CTX_MUTATION_METHOD.search(source):
        return True
    return False


def _walk_for_painless_mutations(node: Any) -> bool:
    """Recurse into a JSON-shaped payload looking for mutating Painless.

    A ``script`` block can sit at any nesting depth (top-level
    ``script_score``, ``script_fields``, ``query.script`` filter,
    ``aggs.*.scripted_metric``, …). The walker scans every dict
    descendant; any ``script.source`` that satisfies
    :func:`_is_painless_mutation` returns True.
    """
    if isinstance(node, dict):
        # Two shapes:
        #   "script": "ctx.foo = 1"   (string shorthand)
        #   "script": {"source": "...", "lang": "painless", "params": {...}}
        script = node.get("script")
        if isinstance(script, str) and _is_painless_mutation(script):
            return True
        if isinstance(script, dict):
            source = script.get("source") or script.get("inline")
            if isinstance(source, str) and _is_painless_mutation(source):
                return True
        # Also handle ``scripted_metric`` (aggs) — has ``init_script``,
        # ``map_script``, ``combine_script``, ``reduce_script``.
        for key in ("init_script", "map_script", "combine_script", "reduce_script"):
            val = node.get(key)
            if isinstance(val, str) and _is_painless_mutation(val):
                return True
            if isinstance(val, dict):
                src = val.get("source") or val.get("inline")
                if isinstance(src, str) and _is_painless_mutation(src):
                    return True
        for v in node.values():
            if _walk_for_painless_mutations(v):
                return True
    elif isinstance(node, list):
        for item in node:
            if _walk_for_painless_mutations(item):
                return True
    return False


# ---------------------------------------------------------------------------
# Public entry point — :func:`enforce_read_only`.
# ---------------------------------------------------------------------------


def _normalize_query(query: Any) -> dict[str, Any]:
    """Coerce the cross-dialect ``query`` argument into a dict.

    Supports two shapes the agent / harness emits:
    * **REST descriptor** — ``{"method": "POST", "path": "/idx/_doc/1",
      "body": {...}}``. This is the "raw REST" shape used when the agent
      needs to hit a non-search endpoint.
    * **Search DSL** — ``{"index": "...", "query": {...}, ...}``. The
      common shape for read queries; method defaults to ``GET`` /
      ``POST`` against ``_search`` so it is never destructive on its
      own. Read-side scripts inside the DSL are still walked for
      mutating Painless.

    JSON-encoded strings are accepted (mirrors :meth:`execute`).
    """
    if isinstance(query, str):
        try:
            query = json.loads(query)
        except json.JSONDecodeError as e:
            raise ValueError(
                "enforce_read_only expects a dict or JSON-encoded dict; "
                f"could not parse string: {e}"
            ) from e
    if not isinstance(query, dict):
        raise ValueError(
            "enforce_read_only expects a dict (REST descriptor or search "
            f"DSL), got {type(query).__name__}"
        )
    return query


def _check_admin_endpoint(method: str, path: str) -> None:
    """Always-block admin endpoints. Independent of access_mode."""
    for substring, methods in _ADMIN_ALWAYS_BLOCKED.items():
        if substring in path:
            if "*" in methods or method in methods:
                logger.warning(
                    "[enforce_read_only_es] admin block %s %s (matches %r)",
                    method, path, substring,
                )
                raise ReadOnlyViolationError(READ_ONLY_ERROR_MSG)


def _check_destructive_endpoint(method: str, path: str) -> None:
    """Block endpoints listed in :data:`_DESTRUCTIVE_WRITE_ENDPOINTS`."""
    for substring, methods in _DESTRUCTIVE_WRITE_ENDPOINTS.items():
        if substring in path and method in methods:
            logger.warning(
                "[enforce_read_only_es] write block %s %s (matches %r)",
                method, path, substring,
            )
            raise ReadOnlyViolationError(READ_ONLY_ERROR_MSG)


def _check_index_ddl(method: str, path: str) -> None:
    """Block index DDL: ``PUT /<index>`` and ``DELETE /<index>``.

    The shape that matters: a path whose first non-empty segment does
    NOT start with an underscore (it is a real index name) and which
    has no further underscore-segment after it — i.e., the path *is*
    the index. This is the create-index / delete-index surface.
    """
    if method not in _INDEX_DDL_METHODS:
        return
    # Strip leading slash and split.
    segments = [s for s in path.split("/") if s]
    if not segments:
        return
    # Endpoint-style API paths (``_search``, ``_cat``, ``_cluster``,
    # ``_security``, ``_ml``, ...) are not index DDL.
    if segments[0].startswith("_"):
        return
    # ``PUT /<index>`` — exactly one segment is index DDL.
    if len(segments) == 1:
        logger.warning(
            "[enforce_read_only_es] index DDL block %s %s", method, path,
        )
        raise ReadOnlyViolationError(READ_ONLY_ERROR_MSG)
    # ``PUT /<index>/_doc/<id>`` and ``DELETE /<index>/_doc/<id>`` —
    # the doc-mutation surface.
    if "_doc" in segments and method in {"PUT", "DELETE"}:
        logger.warning(
            "[enforce_read_only_es] _doc/<id> block %s %s", method, path,
        )
        raise ReadOnlyViolationError(READ_ONLY_ERROR_MSG)
    # ``PUT /<index>/_mapping`` — schema mutation.
    if "_mapping" in segments and method in {"PUT", "POST"}:
        logger.warning(
            "[enforce_read_only_es] _mapping DDL block %s %s", method, path,
        )
        raise ReadOnlyViolationError(READ_ONLY_ERROR_MSG)
    # ``PUT /<index>/_settings`` — settings mutation.
    if "_settings" in segments and method in {"PUT", "POST"}:
        logger.warning(
            "[enforce_read_only_es] _settings DDL block %s %s", method, path,
        )
        raise ReadOnlyViolationError(READ_ONLY_ERROR_MSG)


def enforce_read_only(query: Any) -> None:
    """Block destructive Elasticsearch operations.

    The enforcement is dialect-specific.

    Three checks, each loud (a hit raises
    :class:`ReadOnlyViolationError` carrying ``READ_ONLY_ERROR_MSG``):

    1. **Admin endpoints** are always blocked, regardless of
       any caller-side mode. ``_security/*``, ``_cluster/settings``
       (PUT/POST), ``_snapshot``, ``_slm/*``, etc.
    2. **Destructive REST endpoints** —
       ``_delete_by_query``, ``_update_by_query``, ``_update``,
       ``_bulk``, ``_reindex``, ``_doc/<id>`` (PUT/DELETE), index DDL
       (``PUT /<index>``, ``DELETE /<index>``), pipeline DDL
       (``_ingest/pipeline``), watcher rules (``_watcher/watch``), ML
       jobs (``_ml/anomaly_detectors``), index-management surfaces
       (``_close``, ``_open``, ``_aliases``).
    3. **Painless mutations inside script bodies** — any
       ``ctx.*`` write detected best-effort.

    Caller is responsible for passing this ``query`` only when the
    connection is ``access_mode == read_only`` (admin endpoints are
    blocked unconditionally so it is always safe to call). Mirrors the
    Postgres pattern in :mod:`datalic_postgresql.exec`.

    Args:
        query: REST descriptor ``{"method", "path", "body"}`` or a
            search DSL dict (``{"index", "query", ...}``). JSON-encoded
            strings are accepted.

    Raises:
        ReadOnlyViolationError: if the query targets any blocked
            surface above.
        ValueError: if ``query`` is neither dict nor JSON-encoded dict.
    """
    payload = _normalize_query(query)

    method = str(payload.get("method", "GET")).upper()
    path = str(payload.get("path", "") or "")
    body = payload.get("body")
    if body is None:
        # Search-DSL shape: the dict itself is the body, sans `index`
        # and `method` / `path`. Treat the entire dict as the body so
        # Painless walking sees its `script` blocks.
        body = {k: v for k, v in payload.items()
                if k not in {"method", "path", "index", "_index"}}

    # 1. Admin endpoints — always blocked.
    _check_admin_endpoint(method, path)

    # 2. Destructive REST endpoints + index DDL.
    _check_destructive_endpoint(method, path)
    _check_index_ddl(method, path)

    # 3. Painless mutation walk on the body. Even on a benign endpoint
    # (e.g., ``_search``), a ``script`` field with ``ctx.*`` writes
    # would be a write-bypass.
    if _walk_for_painless_mutations(body):
        logger.warning(
            "[enforce_read_only_es] painless mutation block on %s %s",
            method, path,
        )
        raise ReadOnlyViolationError(READ_ONLY_ERROR_MSG)


# ---------------------------------------------------------------------------
# Introspection helpers.
#
# Elasticsearch has no "database" abstraction — a cluster contains many
# indices, period. The ``introspect_scope`` contract
# wants ``{"databases": [...], "objects": [IntrospectedObject, ...]}``
# so the wizard UI can render the same shape across dialects. We map
# ES → that shape by treating the cluster as a single logical
# "database" and listing every index / alias / data stream as an
# object.
# ---------------------------------------------------------------------------


def classify_index_object(
    name: str,
    *,
    object_type: str,
    is_writable_target: bool = True,
    docs_count: int | None = None,
    extra: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Build a single ``IntrospectedObject``-shaped dict.

 The ES dialect uses three values for
    ``object_type``: ``index``, ``index_alias``, ``data_stream``.
    ``is_federation_route`` is always ``False`` for ES — there is no
    cross-cluster equivalent of FDW / dblink in scope here (CCS is a
    separate Phase-5 limitation).
    """
    obj: dict[str, Any] = {
        "name": name,
        "schema": None,        # ES has no schema namespace
        "database": None,      # filled in by the caller (cluster name)
        "object_type": object_type,
        "is_writable_target": is_writable_target,
        "is_federation_route": False,
        "row_count": docs_count,
    }
    if extra:
        obj.update(extra)
    return obj


def filter_system_indices(names: Iterable[str]) -> list[str]:
    """Return the input names with ES-managed system indices removed.

    Helper for callers that have a flat list of index names and want
    the user-facing subset.
    """
    return [n for n in names if not is_system_index(n)]
