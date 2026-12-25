"""Compile the structured metadata-filter dict into a YQL boolean expression.

Same structured shape as the other vector drivers:
``{"<field>": <scalar>}``, ``{"<field>": [<v>, ...]}`` (any of),
``{"<field>": {"$eq"|"$ne"|"$gt"|"$gte"|"$lt"|"$lte": <v>}}``,
``{"<field>": {"$in"|"$nin": [...]}}``, ``{"$and": [...]}``, ``{"$or": [...]}``,
``{"$not": {...}}``. Strings match with ``contains`` (YQL's string match),
numbers and booleans with ``=`` / comparison operators. ``$exists`` raises:
YQL cannot test for a missing attribute.
"""

from __future__ import annotations

import json
import re
from typing import Any

_FIELD_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_.]*$")
_COMPARE = {"$gt": ">", "$gte": ">=", "$lt": "<", "$lte": "<="}


def _field(name: Any) -> str:
    if not isinstance(name, str) or not _FIELD_RE.match(name):
        raise ValueError(f"invalid filter field name: {name!r}")
    return name


def _number(value: Any) -> str:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f"range comparison needs a number, got {value!r}")
    return repr(value)


def _eq(field: str, value: Any) -> str:
    if isinstance(value, bool):  # before int: isinstance(True, int) is True
        return f"{field} = {'true' if value else 'false'}"
    if isinstance(value, (int, float)):
        return f"{field} = {value!r}"
    if isinstance(value, str):
        return f"{field} contains {json.dumps(value)}"
    raise ValueError(f"unsupported filter value type: {type(value).__name__}")


def _any_of(field: str, values: Any) -> str:
    if not isinstance(values, list) or not values:
        raise ValueError("$in / $nin need a non-empty list")
    return "(" + " or ".join(_eq(field, v) for v in values) + ")"


def _field_clause(field: str, cond: Any) -> str:
    if isinstance(cond, list):
        return _any_of(field, cond)
    if not isinstance(cond, dict):
        return _eq(field, cond)
    parts: list[str] = []
    for op, value in cond.items():
        if op == "$eq":
            parts.append(_eq(field, value))
        elif op == "$ne":
            parts.append(f"!({_eq(field, value)})")
        elif op in _COMPARE:
            parts.append(f"{field} {_COMPARE[op]} {_number(value)}")
        elif op == "$in":
            parts.append(_any_of(field, value))
        elif op == "$nin":
            parts.append(f"!{_any_of(field, value)}")
        else:
            raise ValueError(f"unknown or inexpressible filter operator for Vespa: {op!r}")
    if not parts:
        raise ValueError(f"empty condition for field {field!r}")
    return " and ".join(parts)


def compile_filter(spec: Any) -> str | None:
    """Return the YQL boolean expression for ``spec`` (None for no filter)."""
    if spec is None:
        return None
    if not isinstance(spec, dict):
        raise ValueError(f"filter must be a dict, got {type(spec).__name__}")
    clauses: list[str] = []
    for key, value in spec.items():
        if key in ("$and", "$or"):
            if not isinstance(value, list) or not value:
                raise ValueError(f"{key} needs a non-empty list of filters")
            inner = [c for c in (compile_filter(v) for v in value) if c]
            joiner = " and " if key == "$and" else " or "
            clauses.append("(" + joiner.join(f"({c})" for c in inner) + ")")
        elif key == "$not":
            inner_clause = compile_filter(value)
            if not inner_clause:
                raise ValueError("$not needs a non-empty filter")
            clauses.append(f"!({inner_clause})")
        elif key.startswith("$"):
            raise ValueError(f"unknown or inexpressible filter operator for Vespa: {key!r}")
        else:
            clauses.append(_field_clause(_field(key), value))
    return " and ".join(clauses) or None


__all__ = ["compile_filter"]
