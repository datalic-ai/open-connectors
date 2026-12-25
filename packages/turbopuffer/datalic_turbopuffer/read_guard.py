"""Read-only allowlist for turbopuffer requests.

turbopuffer's HTTP API takes writes (``upsert_rows``, ``patch_rows``,
``deletes``, ``delete_by_filter``, ``copy_from_namespace``) on the same
namespace resource it queries, so the guard is fail-closed on three levels:

1. **Endpoints** (:func:`check_endpoint`): only ``POST
   /v2/namespaces/<ns>/query``, namespace listing and the namespace's schema /
   metadata reads pass. ``POST /v2/namespaces/<ns>`` (every write), ``DELETE``,
   schema updates and anything else are refused.
2. **Write keys at any depth** (:func:`find_write_key`): a query body that
   contains any write key anywhere in its tree is refused — even nested where
   the server would ignore it.
3. **The query shape** (:func:`validate_query`): every top-level key must be a
   query parameter; ``rank_by``, ``filters`` and ``aggregate_by`` are checked
   against their grammar (operator names on an allowlist). The namespace name
   goes into a URL path, so it must be a plain name.
"""

from __future__ import annotations

import json
import logging
import re
from dataclasses import dataclass
from typing import Any

from datalic_db_core.read_only import READ_ONLY_ERROR_MSG, ReadOnlyViolationError

logger = logging.getLogger(__name__)

_NAME_RE = re.compile(r"^[A-Za-z0-9_][A-Za-z0-9_.-]{0,127}$")
_SEG = r"[A-Za-z0-9_][A-Za-z0-9_.-]*"

_READ_ENDPOINTS: tuple[tuple[str, re.Pattern[str]], ...] = tuple(
    (m, re.compile(p)) for m, p in (
        ("GET", r"^/v1/namespaces$"),
        ("GET", rf"^/v1/namespaces/{_SEG}/schema$"),
        ("GET", rf"^/v1/namespaces/{_SEG}/metadata$"),
        ("POST", rf"^/v2/namespaces/{_SEG}/query$"),
    )
)

#: Keys that only appear in write requests. Refused anywhere in a query body.
WRITE_KEYS = frozenset({
    "upsert_rows", "upsert_columns", "patch_rows", "patch_columns", "deletes",
    "delete_by_filter", "copy_from_namespace", "schema", "distance_metric",
    "encryption", "upsert_condition", "patch_condition", "delete_condition",
    "disable_backpressure", "write",
})

QUERY_KEYS = frozenset({
    "namespace", "rank_by", "top_k", "limit", "filters", "include_attributes",
    "exclude_attributes", "aggregate_by", "group_by", "consistency", "vector_encoding",
})

FILTER_OPS = frozenset({
    "Eq", "NotEq", "In", "NotIn", "Lt", "Lte", "Gt", "Gte", "Glob", "NotGlob",
    "IGlob", "NotIGlob", "Contains", "NotContains", "ContainsAny", "NotContainsAny",
    "AnyLt", "AnyLte", "AnyGt", "AnyGte", "ContainsAllTokens", "ContainsTokenSequence",
    "Regex",
})
_BOOL_OPS = frozenset({"And", "Or"})
_RANK_COMBINERS = frozenset({"Sum", "Max", "Product"})
_AGG_FUNCS = frozenset({"Count", "Sum"})
_DIRECTIONS = frozenset({"asc", "desc"})


@dataclass(frozen=True)
class TpufRequest:
    """A query that passed the guard."""

    namespace: str
    body: dict[str, Any]


def _refuse(reason: str) -> ReadOnlyViolationError:
    logger.warning("[turbopuffer.read_guard] refused: %s", reason)
    return ReadOnlyViolationError(f"{READ_ONLY_ERROR_MSG} ({reason})")


def check_namespace(name: Any) -> str:
    """Return ``name`` if it is a plain namespace name, else raise ValueError."""
    if not isinstance(name, str) or not _NAME_RE.match(name) or ".." in name:
        raise ValueError(f"invalid turbopuffer namespace: {name!r}")
    return name


def check_endpoint(method: str, path: str) -> None:
    """Refuse any HTTP call that is not one of the read endpoints."""
    m = (method or "").upper()
    if ".." not in (path or ""):
        for allowed_method, pattern in _READ_ENDPOINTS:
            if m == allowed_method and pattern.match(path or ""):
                return
    raise _refuse(f"{m} {path} is not a read endpoint")


def find_write_key(node: Any, path: str = "$") -> str | None:
    """Path of the first write key anywhere in ``node``, or None."""
    if isinstance(node, dict):
        for key, value in node.items():
            here = f"{path}.{key}"
            if key in WRITE_KEYS:
                return here
            hit = find_write_key(value, here)
            if hit:
                return hit
    elif isinstance(node, list):
        for i, value in enumerate(node):
            hit = find_write_key(value, f"{path}[{i}]")
            if hit:
                return hit
    return None


def _attr(name: Any, where: str) -> None:
    if not isinstance(name, str) or not name:
        raise ValueError(f"{where}: attribute name must be a non-empty string")


def check_filters(f: Any, where: str = "filters") -> None:
    """Validate a filter tree: ``[attr, Op, value]``, ``[And|Or, [...]]``, ``[Not, f]``."""
    if not isinstance(f, list) or not f:
        raise ValueError(f"{where}: a filter is a non-empty list")
    head = f[0]
    if head in _BOOL_OPS:
        if len(f) != 2 or not isinstance(f[1], list) or not f[1]:
            raise ValueError(f'{where}: ["{head}", [<filter>, ...]] expected')
        for i, sub in enumerate(f[1]):
            check_filters(sub, f"{where}[{i}]")
        return
    if head == "Not":
        if len(f) != 2:
            raise ValueError(f'{where}: ["Not", <filter>] expected')
        check_filters(f[1], f"{where}.Not")
        return
    if len(f) != 3:
        raise ValueError(f"{where}: [<attribute>, <Op>, <value>] expected")
    _attr(head, where)
    if f[1] not in FILTER_OPS:
        raise _refuse(f"{where}: filter operator {f[1]!r} is not on the allowlist")


def check_rank_by(r: Any, where: str = "rank_by") -> None:
    """Validate ``rank_by``: vector ANN/kNN, BM25, attribute order, or Sum/Max/Product."""
    if not isinstance(r, list) or len(r) < 2:
        raise ValueError(f"{where}: rank_by is a list like [<attr>, <how>, ...]")
    head = r[0]
    if head in _RANK_COMBINERS:
        if not isinstance(r[1], list) or not r[1]:
            raise ValueError(f'{where}: ["{head}", [<rank_by>, ...]] expected')
        for i, sub in enumerate(r[1]):
            check_rank_by(sub, f"{where}[{i}]")
        return
    _attr(head, where)
    how = r[1]
    if how in ("ANN", "kNN"):
        vec = r[2] if len(r) == 3 else None
        if not isinstance(vec, (list, str)) or not vec:
            raise ValueError(f"{where}: vector ranking needs a query vector")
        if isinstance(vec, list):
            for v in vec:
                if isinstance(v, bool) or not isinstance(v, (int, float)):
                    raise ValueError(f"{where}: vector elements must be numbers")
    elif how == "BM25":
        if len(r) != 3 or not isinstance(r[2], str):
            raise ValueError(f'{where}: [<attr>, "BM25", "<text>"] expected')
    elif how in _DIRECTIONS:
        if len(r) != 2:
            raise ValueError(f'{where}: [<attr>, "asc"|"desc"] expected')
    else:
        raise _refuse(f"{where}: ranking {how!r} is not on the allowlist")


def check_aggregate_by(a: Any) -> None:
    """Validate ``aggregate_by``: ``{"<label>": ["Count"] | ["Sum", "<attr>"]}``."""
    if not isinstance(a, dict) or not a:
        raise ValueError("aggregate_by is an object of label -> aggregate")
    for label, spec in a.items():
        if not isinstance(spec, list) or not spec or spec[0] not in _AGG_FUNCS:
            raise _refuse(f"aggregate_by.{label}: aggregate {spec!r} is not on the allowlist")
        for arg in spec[1:]:
            _attr(arg, f"aggregate_by.{label}")


def validate_query(query: Any) -> TpufRequest:
    """Validate the model-written query object; return the body to POST."""
    if isinstance(query, str):
        try:
            query = json.loads(query)
        except json.JSONDecodeError as e:
            raise ValueError(f"turbopuffer query must be one JSON object: {e}") from e
    if not isinstance(query, dict):
        raise ValueError('turbopuffer query must be one JSON object like {"namespace": "<ns>", ...}')
    hit = find_write_key(query)
    if hit:
        raise _refuse(f"write key at {hit}")
    unknown = sorted(set(query) - QUERY_KEYS)
    if unknown:
        raise _refuse(f"keys {unknown} are not query parameters")
    body = dict(query)
    namespace = check_namespace(body.pop("namespace", None))
    if "rank_by" in body:
        check_rank_by(body["rank_by"])
    if "filters" in body:
        check_filters(body["filters"])
    if "aggregate_by" in body:
        check_aggregate_by(body["aggregate_by"])
    if "group_by" in body:
        if not isinstance(body["group_by"], list) or not body["group_by"]:
            raise ValueError("group_by is a non-empty list of attribute names")
        for g in body["group_by"]:
            _attr(g, "group_by")
        if "aggregate_by" not in body:
            raise ValueError("group_by needs aggregate_by")
    if "rank_by" not in body and "aggregate_by" not in body:
        raise ValueError('a query needs "rank_by" (rows) or "aggregate_by" (aggregates)')
    return TpufRequest(namespace=namespace, body=body)


__all__ = [
    "FILTER_OPS",
    "QUERY_KEYS",
    "TpufRequest",
    "WRITE_KEYS",
    "check_aggregate_by",
    "check_endpoint",
    "check_filters",
    "check_namespace",
    "check_rank_by",
    "find_write_key",
    "validate_query",
]
