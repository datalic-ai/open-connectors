"""Compile the structured metadata-filter dict into a Meilisearch filter string.

``vector_search(filter=...)`` takes a structured dict, the same shape across
vector drivers; this module turns it into Meilisearch's filter expression
language. The syntax lives here, in the dialect's own package.

Accepted shape (a Mongo-like subset):

* ``{"<field>": <scalar>}`` -> ``<field> = <scalar>``
* ``{"<field>": [<v>, ...]}`` -> ``<field> IN [<v>, ...]``
* ``{"<field>": {"$eq"|"$ne"|"$gt"|"$gte"|"$lt"|"$lte": <scalar>}}``
* ``{"<field>": {"$in"|"$nin": [<v>, ...]}}``
* ``{"<field>": {"$exists": true|false}}``
* ``{"$and": [<filter>, ...]}`` / ``{"$or": [<filter>, ...]}`` / ``{"$not": <filter>}``

Several keys in one dict are ANDed. An unknown operator raises — a filter the
driver cannot express is never dropped (the search would run unfiltered).
"""

from __future__ import annotations

import re
from typing import Any

_FIELD_RE = re.compile(r"^[A-Za-z0-9_][A-Za-z0-9_.-]*$")

_COMPARE = {"$eq": "=", "$ne": "!=", "$gt": ">", "$gte": ">=", "$lt": "<", "$lte": "<="}


def _field(name: Any) -> str:
    if not isinstance(name, str) or not _FIELD_RE.match(name):
        raise ValueError(f"invalid filter field name: {name!r}")
    return name


def _literal(value: Any) -> str:
    # bool before numbers: isinstance(True, int) is True.
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, (int, float)):
        return repr(value)
    if isinstance(value, str):
        escaped = value.replace("\\", "\\\\").replace('"', '\\"')
        return f'"{escaped}"'
    raise ValueError(f"unsupported filter value type: {type(value).__name__}")


def _list(values: Any) -> str:
    if not isinstance(values, list) or not values:
        raise ValueError("$in / $nin need a non-empty list")
    return "[" + ", ".join(_literal(v) for v in values) + "]"


def _field_clause(field: str, cond: Any) -> str:
    if isinstance(cond, list):
        return f"{field} IN {_list(cond)}"
    if not isinstance(cond, dict):
        return f"{field} = {_literal(cond)}"
    parts: list[str] = []
    for op, value in cond.items():
        if op in _COMPARE:
            parts.append(f"{field} {_COMPARE[op]} {_literal(value)}")
        elif op == "$in":
            parts.append(f"{field} IN {_list(value)}")
        elif op == "$nin":
            parts.append(f"{field} NOT IN {_list(value)}")
        elif op == "$exists":
            parts.append(f"{field} EXISTS" if value else f"{field} NOT EXISTS")
        else:
            raise ValueError(f"unknown filter operator: {op!r}")
    if not parts:
        raise ValueError(f"empty condition for field {field!r}")
    return " AND ".join(parts)


def compile_filter(spec: Any) -> str | None:
    """Return the Meilisearch filter string for ``spec`` (None for no filter)."""
    if spec is None:
        return None
    if not isinstance(spec, dict):
        raise ValueError(f"filter must be a dict, got {type(spec).__name__}")
    if not spec:
        return None
    clauses: list[str] = []
    for key, value in spec.items():
        if key in ("$and", "$or"):
            if not isinstance(value, list) or not value:
                raise ValueError(f"{key} needs a non-empty list of filters")
            inner = [compile_filter(v) for v in value]
            joiner = " AND " if key == "$and" else " OR "
            clauses.append("(" + joiner.join(f"({c})" for c in inner if c) + ")")
        elif key == "$not":
            inner_clause = compile_filter(value)
            if not inner_clause:
                raise ValueError("$not needs a non-empty filter")
            clauses.append(f"NOT ({inner_clause})")
        elif key.startswith("$"):
            raise ValueError(f"unknown filter operator: {key!r}")
        else:
            clauses.append(_field_clause(_field(key), value))
    return " AND ".join(clauses)


__all__ = ["compile_filter"]
