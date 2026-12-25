"""Strict read-only guard for the Firestore structured-query JSON shape.

Firestore has no query *language*: a read is a structured query built from a
collection reference plus filters, ordering, a projection, a limit/offset and
optional server-side aggregations. The model writes that structure as one JSON
object (see :mod:`datalic_firestore.authoring`), and this module decides —
before anything reaches the client library — that the object is exactly that
and nothing else.

The guard is an allowlist, not a denylist:

* Only the keys in :data:`ALLOWED_TOP_LEVEL_KEYS` may appear at the top level.
  A write verb (``set``, ``update``, ``delete``, ``batch``, ``transaction``…)
  is refused with a message naming it; any other unknown key is refused too.
* A ``where`` is either a list of conditions (implicit AND) or a composite
  ``{"and": [...]}`` / ``{"or": [...]}``. Each condition is exactly
  ``[<field>, <operator>, <value>]`` with an operator from
  :data:`ALLOWED_OPERATORS`.
* ``aggregate`` maps an alias to exactly one of ``count`` / ``sum`` / ``avg``.
* Collection paths, field paths and aliases are validated; reserved
  ``__name__``-style fields and path traversal segments are refused.
* Anything unparseable (a string that is not JSON, a non-object payload, a
  ``bool`` where a number belongs, nesting deeper than :data:`MAX_DEPTH`) is
  refused — a payload the guard cannot read is a payload it cannot vouch for.
"""

from __future__ import annotations

import json
import logging
import re
from typing import Any

from datalic_db_core.read_guard import ReadOnlyQueryError

logger = logging.getLogger(__name__)

#: Every key a read query may carry at the top level.
ALLOWED_TOP_LEVEL_KEYS: frozenset[str] = frozenset({
    "collection",
    "collection_group",
    "where",
    "order_by",
    "limit",
    "offset",
    "select",
    "aggregate",
})

#: Firestore comparison operators (the client library's ``op_string`` set).
ALLOWED_OPERATORS: frozenset[str] = frozenset({
    "==", "!=", "<", "<=", ">", ">=",
    "array-contains", "array-contains-any", "in", "not-in",
})

#: Composite filter keys inside ``where``.
COMPOSITE_KEYS: frozenset[str] = frozenset({"and", "or"})

#: Aggregation functions Firestore evaluates server-side.
ALLOWED_AGGREGATIONS: frozenset[str] = frozenset({"count", "sum", "avg"})

#: Sort directions accepted in ``order_by``.
ALLOWED_DIRECTIONS: frozenset[str] = frozenset({"asc", "desc"})

#: Keys that name a write / admin operation. They are refused anyway (they are
#: not in the allowlist); listing them gives the model a precise reason.
WRITE_VERBS: frozenset[str] = frozenset({
    "set", "create", "add", "update", "delete", "remove", "upsert", "merge",
    "batch", "bulk_writer", "bulkwriter", "transaction", "commit", "write",
    "writes", "recursive_delete", "drop", "import", "export", "index", "rules",
})

#: Hard limits — Firestore's own caps where it has one.
MAX_DEPTH = 32
MAX_IN_VALUES = 30
MAX_AGGREGATIONS = 5
MAX_ORDER_BY = 8
MAX_SELECT = 100
MAX_FILTERS = 100

_ALIAS_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,63}$")
_SEGMENT_RE = re.compile(r"^[^/\x00-\x1f]{1,1500}$")
_FIELD_RE = re.compile(r"^[^\x00-\x1f]{1,1500}$")

_LIST_OPERATORS = frozenset({"in", "not-in", "array-contains-any"})


def _refuse(reason: str) -> ReadOnlyQueryError:
    logger.warning("[firestore read guard] refused: %s", reason)
    return ReadOnlyQueryError(f"Firestore read-only guard: {reason}")


def _check_depth(value: Any, depth: int = 0) -> None:
    if depth > MAX_DEPTH:
        raise _refuse(f"payload nests deeper than {MAX_DEPTH} levels")
    if isinstance(value, dict):
        for v in value.values():
            _check_depth(v, depth + 1)
    elif isinstance(value, list):
        for v in value:
            _check_depth(v, depth + 1)


def _is_int(value: Any) -> bool:
    # bool is an int subclass — a ``true`` limit is not a number.
    return isinstance(value, int) and not isinstance(value, bool)


def _check_segment(seg: str, what: str) -> None:
    if not _SEGMENT_RE.match(seg) or seg in (".", ".."):
        raise _refuse(f"invalid {what} segment {seg!r}")
    if seg.startswith("__") and seg.endswith("__"):
        raise _refuse(f"reserved {what} segment {seg!r}")


def check_collection_path(path: Any, *, group: bool = False) -> str:
    """Validate a collection path (``a`` or ``a/<doc>/b``) or a group id."""
    if not isinstance(path, str) or not path.strip():
        raise _refuse("'collection' must be a non-empty string")
    segments = path.strip("/").split("/")
    for seg in segments:
        _check_segment(seg, "collection path")
    if group and len(segments) != 1:
        raise _refuse("a collection_group query names one collection id, not a path")
    if len(segments) % 2 != 1:
        raise _refuse(
            f"{path!r} is a document path; a query targets a collection "
            "(an odd number of path segments)"
        )
    return "/".join(segments)


def check_field_path(field: Any) -> str:
    """Validate a dotted field path used in a filter, sort or projection."""
    if not isinstance(field, str) or not _FIELD_RE.match(field):
        raise _refuse(f"invalid field path {field!r}")
    for part in field.split("."):
        if not part:
            raise _refuse(f"invalid field path {field!r}")
        if part.startswith("__") and part.endswith("__"):
            raise _refuse(f"reserved field {part!r} is not queryable here")
    return field


def _check_value(op: str, value: Any) -> None:
    if op in _LIST_OPERATORS:
        if not isinstance(value, list) or not value:
            raise _refuse(f"operator {op!r} needs a non-empty list value")
        if len(value) > MAX_IN_VALUES:
            raise _refuse(f"operator {op!r} accepts at most {MAX_IN_VALUES} values")
        return
    if value is None and op not in ("==", "!="):
        raise _refuse(f"null can only be compared with == or !=, not {op!r}")
    if isinstance(value, (str, int, float, bool, dict, list)) or value is None:
        return
    raise _refuse(f"unsupported filter value type {type(value).__name__}")


def _check_condition(cond: Any, counter: list[int]) -> None:
    counter[0] += 1
    if counter[0] > MAX_FILTERS:
        raise _refuse(f"more than {MAX_FILTERS} filter conditions")
    if isinstance(cond, dict):
        _check_composite(cond, counter)
        return
    if not isinstance(cond, list) or len(cond) != 3:
        raise _refuse(
            "each where condition is [<field>, <operator>, <value>] "
            f"or a composite {{\"and\"|\"or\": [...]}}; got {cond!r}"
        )
    field, op, value = cond
    check_field_path(field)
    if not isinstance(op, str) or op not in ALLOWED_OPERATORS:
        raise _refuse(f"operator {op!r} is not an allowed Firestore comparison")
    _check_value(op, value)


def _check_composite(node: dict, counter: list[int]) -> None:
    if len(node) != 1:
        raise _refuse(f"a composite filter has exactly one key (and/or); got {sorted(node)}")
    (key, items), = node.items()
    if key not in COMPOSITE_KEYS:
        raise _refuse(f"unknown composite filter key {key!r}")
    if not isinstance(items, list) or not items:
        raise _refuse(f"composite {key!r} needs a non-empty list of conditions")
    for item in items:
        _check_condition(item, counter)


def check_where(where: Any) -> Any:
    """Validate a ``where`` clause (list = implicit AND, or a composite dict)."""
    counter = [0]
    if isinstance(where, list):
        for cond in where:
            _check_condition(cond, counter)
        return where
    if isinstance(where, dict):
        _check_composite(where, counter)
        return where
    raise _refuse("'where' must be a list of conditions or an and/or composite")


def _check_order_by(order_by: Any) -> None:
    if not isinstance(order_by, list) or len(order_by) > MAX_ORDER_BY:
        raise _refuse(f"'order_by' must be a list of at most {MAX_ORDER_BY} entries")
    for entry in order_by:
        if isinstance(entry, str):
            check_field_path(entry)
            continue
        if not isinstance(entry, list) or len(entry) != 2:
            raise _refuse(f"each order_by entry is [<field>, \"asc\"|\"desc\"]; got {entry!r}")
        check_field_path(entry[0])
        if not isinstance(entry[1], str) or entry[1].lower() not in ALLOWED_DIRECTIONS:
            raise _refuse(f"order_by direction must be asc or desc; got {entry[1]!r}")


def _check_aggregate(agg: Any) -> None:
    if not isinstance(agg, dict) or not agg:
        raise _refuse("'aggregate' must be a non-empty object of <alias>: {fn: field}")
    if len(agg) > MAX_AGGREGATIONS:
        raise _refuse(f"Firestore evaluates at most {MAX_AGGREGATIONS} aggregations per query")
    for alias, spec in agg.items():
        if not isinstance(alias, str) or not _ALIAS_RE.match(alias):
            raise _refuse(f"invalid aggregation alias {alias!r}")
        if not isinstance(spec, dict) or len(spec) != 1:
            raise _refuse(f"aggregation {alias!r} must be exactly one of count/sum/avg")
        (fn, field), = spec.items()
        if fn not in ALLOWED_AGGREGATIONS:
            raise _refuse(f"aggregation function {fn!r} is not allowed")
        if fn == "count":
            if field is not None:
                raise _refuse("count takes no field (use null)")
        else:
            check_field_path(field)


def enforce_read_only_firestore(query: Any) -> dict[str, Any]:
    """Return the validated query object, or raise ``ReadOnlyQueryError``.

    Accepts a dict, or a string holding one JSON object. Everything else —
    and every key, operator, or shape outside the allowlist — is refused.
    """
    if isinstance(query, str):
        if not query.strip():
            raise _refuse("empty query")
        try:
            query = json.loads(query)
        except json.JSONDecodeError as e:
            raise _refuse(f"query is not a JSON object ({e.msg})") from e
    if not isinstance(query, dict):
        raise _refuse(f"query must be a JSON object; got {type(query).__name__}")
    _check_depth(query)

    for key in query:
        if not isinstance(key, str):
            raise _refuse(f"non-string key {key!r}")
        if key.lower() in WRITE_VERBS:
            raise _refuse(f"{key!r} is a write/admin operation; this connection only reads")
        if key not in ALLOWED_TOP_LEVEL_KEYS:
            raise _refuse(f"unknown key {key!r}; allowed: {sorted(ALLOWED_TOP_LEVEL_KEYS)}")

    group = query.get("collection_group", False)
    if not isinstance(group, bool):
        raise _refuse("'collection_group' must be true or false")
    if "collection" not in query:
        raise _refuse("'collection' is required")
    check_collection_path(query["collection"], group=group)

    if "where" in query:
        check_where(query["where"])
    if "order_by" in query:
        _check_order_by(query["order_by"])
    for key in ("limit", "offset"):
        if key in query:
            value = query[key]
            if not _is_int(value) or value < 0 or (key == "limit" and value == 0):
                raise _refuse(f"'{key}' must be a positive integer; got {value!r}")
    if "select" in query:
        select = query["select"]
        if not isinstance(select, list) or not select or len(select) > MAX_SELECT:
            raise _refuse("'select' must be a non-empty list of field paths")
        for field in select:
            check_field_path(field)
    if "aggregate" in query:
        _check_aggregate(query["aggregate"])
        if "select" in query:
            raise _refuse("'select' and 'aggregate' cannot be combined")
    return query


def is_read_only_firestore(query: Any) -> bool:
    """Boolean form of :func:`enforce_read_only_firestore`."""
    try:
        enforce_read_only_firestore(query)
    except ReadOnlyQueryError:
        return False
    return True


__all__ = [
    "ALLOWED_AGGREGATIONS",
    "ALLOWED_DIRECTIONS",
    "ALLOWED_OPERATORS",
    "ALLOWED_TOP_LEVEL_KEYS",
    "COMPOSITE_KEYS",
    "WRITE_VERBS",
    "check_collection_path",
    "check_field_path",
    "check_where",
    "enforce_read_only_firestore",
    "is_read_only_firestore",
]
