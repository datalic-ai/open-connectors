"""The JSON filter shape this repo accepts, and its compiler to v4 ``Filter``.

Weaviate's Python client expresses filters as chained builder objects
(``Filter.by_property("lang").equal("en")``), which cannot travel as JSON.
This module defines the ONE JSON shape the connector accepts — in queries,
in the exec tool, and in access-policy row filters — and compiles it to the
client's ``Filter`` objects. All compilation lives in this repo: Weaviate
filter syntax never leaks into a cross-dialect repo.

The shape
---------

A filter document is either a **leaf**::

    {"path": "<property>", "op": "<op>", "value": <json>}

with ``op`` one of ``eq``, ``ne``, ``gt``, ``gte``, ``lt``, ``lte``,
``like``, ``contains_any``, ``contains_all``, ``is_null`` — or a
**composite**::

    {"all": [<filter>, ...]}   # AND — every clause must hold
    {"any": [<filter>, ...]}   # OR  — at least one clause must hold

Special path ``"_id"`` filters on the object uuid (ops ``eq``, ``ne``,
``contains_any`` only). ``is_null`` takes a boolean ``value`` (``true`` =
the property is null). ``contains_any`` / ``contains_all`` take a non-empty
list. ``like`` uses Weaviate's ``*`` wildcard syntax.

Anything outside this shape refuses loudly — an unknown op or key is never
guessed at, because a silently dropped filter clause widens the result set
(and, on the access-policy path, widens ACCESS — fail closed).
"""

from __future__ import annotations

from typing import Any

from weaviate.classes.query import Filter
from weaviate.collections.classes.filters import _Filters

# Leaf op name -> Filter builder method name. Defined once; the compiler
# and the docs in the exec tool description must agree on these tokens.
_LEAF_OPS: dict[str, str] = {
    "eq": "equal",
    "ne": "not_equal",
    "gt": "greater_than",
    "gte": "greater_or_equal",
    "lt": "less_than",
    "lte": "less_or_equal",
    "like": "like",
    "contains_any": "contains_any",
    "contains_all": "contains_all",
    "is_null": "is_none",
}

# The object uuid is not a property; it has its own (narrower) builder.
_ID_PATH = "_id"
_ID_OPS = frozenset({"eq", "ne", "contains_any"})

_LEAF_KEYS = frozenset({"path", "op", "value"})


def compile_filter(doc: Any) -> _Filters | None:
    """Compile a JSON filter document into a Weaviate ``Filter`` object.

    ``None`` compiles to ``None`` (no filter). Anything that is not
    ``None``, a leaf, or an ``all``/``any`` composite raises ``ValueError``
    — a filter that cannot be expressed is refused, never dropped.
    """
    if doc is None:
        return None
    if isinstance(doc, _Filters):
        # Already compiled (internal composition path).
        return doc
    if not isinstance(doc, dict):
        raise ValueError(
            f"filter must be a dict (a leaf or an all/any composite), got "
            f"{type(doc).__name__}: {doc!r}"
        )

    keys = set(doc)

    if keys == {"all"} or keys == {"any"}:
        (kind, clauses), = doc.items()
        if not isinstance(clauses, list) or not clauses:
            raise ValueError(
                f'"{kind}" takes a non-empty list of filter documents, got '
                f"{clauses!r}"
            )
        compiled = [compile_filter(c) for c in clauses]
        return Filter.all_of(compiled) if kind == "all" else Filter.any_of(compiled)

    if "path" in keys:
        unknown = keys - _LEAF_KEYS
        if unknown:
            raise ValueError(
                f"unknown filter leaf keys {sorted(unknown)} (a leaf is "
                f'{{"path", "op", "value"}})'
            )
        return _compile_leaf(doc)

    raise ValueError(
        f"unrecognized filter shape with keys {sorted(keys)}: expected a "
        f'leaf {{"path", "op", "value"}} or a composite {{"all": [...]}} / '
        f'{{"any": [...]}}'
    )


def _compile_leaf(doc: dict[str, Any]) -> _Filters:
    path = doc.get("path")
    op = doc.get("op")
    if not isinstance(path, str) or not path:
        raise ValueError(f'filter leaf needs a non-empty string "path", got {path!r}')
    if op not in _LEAF_OPS:
        raise ValueError(
            f"unknown filter op: {op!r} (expected one of {sorted(_LEAF_OPS)})"
        )
    if "value" not in doc:
        raise ValueError(f'filter leaf on {path!r} is missing "value"')
    value = doc["value"]

    if op == "is_null" and not isinstance(value, bool):
        raise ValueError(
            f'op "is_null" takes a boolean value (true = property is null), '
            f"got {value!r}"
        )
    if op in ("contains_any", "contains_all") and (
        not isinstance(value, list) or not value
    ):
        raise ValueError(f'op "{op}" takes a non-empty list value, got {value!r}')

    if path == _ID_PATH:
        if op not in _ID_OPS:
            raise ValueError(
                f'path "_id" (the object uuid) supports ops '
                f"{sorted(_ID_OPS)} only, got {op!r}"
            )
        builder = Filter.by_id()
    else:
        builder = Filter.by_property(path)

    return getattr(builder, _LEAF_OPS[op])(value)
