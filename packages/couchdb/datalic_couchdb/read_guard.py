"""Strict read-only guard for CouchDB request documents.

The model writes one JSON object per query. Two shapes exist:

* **Mango find** — ``{"database": ..., "selector": {...}, "fields": [...],
  "sort": [...], "limit": N, ...}`` sent to ``POST /{db}/_find``.
* **View read** — ``{"database": ..., "view": "<ddoc>/<view>",
  "params": {...}}`` sent to ``GET /{db}/_design/<ddoc>/_view/<view>``.

Neither endpoint writes documents, but the request body still decides what
the server does, so the guard is an allowlist at every level: every
top-level key, every view parameter and every selector operator must be on
a known-read list, and anything else — an unknown key, an operator this
module has not reviewed, a non-JSON value, a nesting deeper than
:data:`MAX_DEPTH` — is refused. Unknown means refused: a key CouchDB adds
in a future release is not trusted until it is reviewed here.

System databases (names starting with ``_``: ``_users``, ``_replicator``,
``_global_changes``) are refused — reading ``_users`` exposes password
hashes and is never an analytics question.
"""

from __future__ import annotations

import json
import logging
import re
from typing import Any

from datalic_db_core.read_guard import ReadOnlyQueryError

logger = logging.getLogger(__name__)

#: Deepest nesting a request may have. Real selectors are a few levels deep;
#: a document nested hundreds of levels is an attack on the walker or server.
MAX_DEPTH = 32

#: Top-level keys of a Mango find request this connector accepts.
#: ``database`` is the connector's own routing key (stripped before sending).
MANGO_KEYS: frozenset[str] = frozenset({
    "database",
    "selector",
    "fields",
    "sort",
    "limit",
    "skip",
    "use_index",
    "bookmark",
    "execution_stats",
    "r",
    "conflicts",
    "stable",
    "update",
})

#: Top-level keys of a view read.
VIEW_KEYS: frozenset[str] = frozenset({"database", "view", "params"})

#: View query parameters that only shape a read. ``attachments`` /
#: ``att_encoding_info`` are reads too but pull binary payloads into a
#: tabular result, so they are left off.
VIEW_PARAMS: frozenset[str] = frozenset({
    "key",
    "keys",
    "startkey",
    "endkey",
    "start_key",
    "end_key",
    "startkey_docid",
    "endkey_docid",
    "start_key_doc_id",
    "end_key_doc_id",
    "limit",
    "skip",
    "descending",
    "group",
    "group_level",
    "reduce",
    "include_docs",
    "inclusive_end",
    "update",
    "stable",
    "conflicts",
    "sorted",
    "update_seq",
})

#: Mango selector operators (combination, condition and array operators).
SELECTOR_OPERATORS: frozenset[str] = frozenset({
    "$and",
    "$or",
    "$nor",
    "$not",
    "$eq",
    "$ne",
    "$lt",
    "$lte",
    "$gt",
    "$gte",
    "$exists",
    "$type",
    "$in",
    "$nin",
    "$size",
    "$mod",
    "$regex",
    "$all",
    "$elemMatch",
    "$allMatch",
    "$keyMapMatch",
    "$beginsWith",
})

_LIST_COMBINATORS = frozenset({"$and", "$or", "$nor"})
_SELECTOR_VALUED = frozenset({"$not", "$elemMatch", "$allMatch", "$keyMapMatch"})

# CouchDB's database-name rule; the leading lowercase letter also excludes
# every ``_``-prefixed system database.
_DB_NAME_RE = re.compile(r"^[a-z][a-z0-9_$()+/-]*$")
_DESIGN_NAME_RE = re.compile(r"^[A-Za-z0-9_][A-Za-z0-9_.\-]*$")


def _refuse(reason: str) -> ReadOnlyQueryError:
    logger.warning("[couchdb read guard] refused: %s", reason)
    return ReadOnlyQueryError(f"CouchDB read-only guard: {reason}")


def validate_database_name(name: Any) -> str:
    """Return ``name`` if it is a legal, non-system CouchDB database name."""
    if not isinstance(name, str) or not _DB_NAME_RE.match(name):
        raise _refuse(
            f"database name {name!r} is not a valid user database "
            "(lowercase letter first; system databases are not readable)"
        )
    return name


def _is_json_scalar(value: Any) -> bool:
    return value is None or isinstance(value, (bool, int, float, str))


def _check_json(value: Any, path: str, depth: int) -> None:
    """Refuse non-JSON values and over-deep nesting anywhere in ``value``."""
    if depth > MAX_DEPTH:
        raise _refuse(f"nesting deeper than {MAX_DEPTH} levels at {path}")
    if _is_json_scalar(value):
        if isinstance(value, float) and value != value:  # NaN is not JSON
            raise _refuse(f"NaN is not a JSON value at {path}")
        return
    if isinstance(value, list):
        for i, item in enumerate(value):
            _check_json(item, f"{path}[{i}]", depth + 1)
        return
    if isinstance(value, dict):
        for k, v in value.items():
            if not isinstance(k, str):
                raise _refuse(f"non-string key {k!r} at {path}")
            _check_json(v, f"{path}.{k}", depth + 1)
        return
    raise _refuse(f"value of type {type(value).__name__} is not JSON at {path}")


def _check_selector(node: Any, path: str, depth: int) -> None:
    """Walk a Mango selector; every ``$``-key must be a known operator."""
    if depth > MAX_DEPTH:
        raise _refuse(f"selector nesting deeper than {MAX_DEPTH} at {path}")
    if isinstance(node, list):
        for i, item in enumerate(node):
            _check_selector(item, f"{path}[{i}]", depth + 1)
        return
    if not isinstance(node, dict):
        return  # a literal operand — already JSON-checked
    for key, value in node.items():
        here = f"{path}.{key}"
        if key.startswith("$"):
            if key not in SELECTOR_OPERATORS:
                raise _refuse(f"selector operator {key!r} is not allowed (at {here})")
            if key in _LIST_COMBINATORS:
                if not isinstance(value, list) or not all(isinstance(v, dict) for v in value):
                    raise _refuse(f"{key} expects a list of selectors (at {here})")
            elif key in _SELECTOR_VALUED and not isinstance(value, dict):
                raise _refuse(f"{key} expects a selector object (at {here})")
        _check_selector(value, here, depth + 1)


def _non_negative_int(value: Any, name: str) -> None:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise _refuse(f"{name!r} must be a non-negative integer, got {value!r}")


def _bool(value: Any, name: str) -> None:
    if not isinstance(value, bool):
        raise _refuse(f"{name!r} must be true or false, got {value!r}")


def _check_mango(query: dict[str, Any]) -> None:
    for key in query:
        if key not in MANGO_KEYS:
            raise _refuse(f"Mango request key {key!r} is not allowed")
    selector = query.get("selector")
    if not isinstance(selector, dict):
        raise _refuse("a Mango request needs a 'selector' object")
    _check_selector(selector, "$.selector", 1)
    fields = query.get("fields")
    if fields is not None and (
        not isinstance(fields, list) or not all(isinstance(f, str) and f for f in fields)
    ):
        raise _refuse("'fields' must be a list of field-name strings")
    sort = query.get("sort")
    if sort is not None:
        if not isinstance(sort, list):
            raise _refuse("'sort' must be a list")
        for item in sort:
            if isinstance(item, str):
                continue
            if (
                isinstance(item, dict) and len(item) == 1
                and next(iter(item.values())) in ("asc", "desc")
            ):
                continue
            raise _refuse(f"sort entry {item!r} must be \"field\" or {{\"field\": \"asc\"|\"desc\"}}")
    for name in ("limit", "skip", "r"):
        if name in query:
            _non_negative_int(query[name], name)
    for name in ("execution_stats", "conflicts", "stable", "update"):
        if name in query:
            _bool(query[name], name)
    use_index = query.get("use_index")
    if use_index is not None and not (
        isinstance(use_index, str)
        or (isinstance(use_index, list) and all(isinstance(u, str) for u in use_index))
    ):
        raise _refuse("'use_index' must be a design-document name or [ddoc, index]")
    bookmark = query.get("bookmark")
    if bookmark is not None and not isinstance(bookmark, str):
        raise _refuse("'bookmark' must be a string")


def split_view_ref(view: Any) -> tuple[str, str]:
    """Split ``"<ddoc>/<view>"`` (optionally ``"_design/<ddoc>/<view>"``) into its names."""
    if not isinstance(view, str):
        raise _refuse("'view' must be \"<design-doc>/<view-name>\"")
    ref = view[len("_design/"):] if view.startswith("_design/") else view
    parts = ref.split("/")
    if len(parts) != 2 or not all(_DESIGN_NAME_RE.match(p) for p in parts):
        raise _refuse(f"view reference {view!r} must be \"<design-doc>/<view-name>\"")
    return parts[0], parts[1]


def _check_view(query: dict[str, Any]) -> None:
    for key in query:
        if key not in VIEW_KEYS:
            raise _refuse(f"view request key {key!r} is not allowed")
    split_view_ref(query.get("view"))
    params = query.get("params", {})
    if not isinstance(params, dict):
        raise _refuse("'params' must be an object")
    for key, value in params.items():
        if key not in VIEW_PARAMS:
            raise _refuse(f"view parameter {key!r} is not allowed")
        if key in ("limit", "skip", "group_level"):
            _non_negative_int(value, key)
        elif key in ("descending", "group", "reduce", "include_docs", "inclusive_end",
                     "stable", "conflicts", "sorted", "update_seq"):
            _bool(value, key)
        elif key == "update":
            if value not in (True, False, "true", "false", "lazy"):
                raise _refuse("view 'update' must be true, false or \"lazy\"")
        elif key == "keys" and not isinstance(value, list):
            raise _refuse("'keys' must be a list")


def enforce_read_only_mango(query: Any) -> dict[str, Any]:
    """Validate a CouchDB request (Mango find or view read); return it as a dict.

    Accepts a dict or a JSON string encoding one. Raises
    :class:`ReadOnlyQueryError` for anything not provably a read.
    """
    if isinstance(query, str):
        if not query.strip():
            raise _refuse("empty query")
        try:
            query = json.loads(query)
        except json.JSONDecodeError as e:
            raise _refuse(f"query is not valid JSON ({e.msg})") from e
    if not isinstance(query, dict):
        raise _refuse(f"query must be a JSON object, got {type(query).__name__}")
    _check_json(query, "$", 0)
    validate_database_name(query.get("database"))
    has_selector = "selector" in query
    has_view = "view" in query
    if has_selector and has_view:
        raise _refuse("a request is either a Mango find (selector) or a view read, not both")
    if has_view:
        _check_view(query)
    elif has_selector:
        _check_mango(query)
    else:
        raise _refuse("request needs either a 'selector' (Mango find) or a 'view'")
    return query


def is_read_only_mango(query: Any) -> bool:
    """Boolean form of :func:`enforce_read_only_mango` (True = accepted)."""
    try:
        enforce_read_only_mango(query)
    except ReadOnlyQueryError:
        return False
    return True


def enforce_read_only_selector(selector: Any) -> dict[str, Any]:
    """Validate a bare Mango selector (used for ``analyze_column`` filters)."""
    if not isinstance(selector, dict):
        raise _refuse("a selector must be a JSON object")
    _check_json(selector, "$", 0)
    _check_selector(selector, "$", 1)
    return selector


__all__ = [
    "MANGO_KEYS",
    "MAX_DEPTH",
    "SELECTOR_OPERATORS",
    "VIEW_KEYS",
    "VIEW_PARAMS",
    "enforce_read_only_mango",
    "enforce_read_only_selector",
    "is_read_only_mango",
    "split_view_ref",
    "validate_database_name",
]
