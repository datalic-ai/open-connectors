"""Compile the structured metadata-filter dict into a Typesense ``filter_by`` string.

Accepted shape (Mongo-like subset, same as the other vector drivers):
``{"<field>": <scalar>}``, ``{"<field>": [<v>, ...]}`` (any of),
``{"<field>": {"$eq"|"$ne"|"$gt"|"$gte"|"$lt"|"$lte": <scalar>}}``,
``{"<field>": {"$in"|"$nin": [...]}}``, ``{"$and": [...]}``, ``{"$or": [...]}``.
Several keys in one dict are ANDed.

``$exists`` and ``$not`` raise: ``filter_by`` cannot express them, and a
filter the driver cannot express is never dropped (the search would run
unfiltered).
"""

from __future__ import annotations

import re
from typing import Any

_FIELD_RE = re.compile(r"^[A-Za-z0-9_][A-Za-z0-9_.-]*$")
_COMPARE = {"$eq": ":=", "$ne": ":!=", "$gt": ":>", "$gte": ":>=", "$lt": ":<", "$lte": ":<="}


def _field(name: Any) -> str:
    if not isinstance(name, str) or not _FIELD_RE.match(name):
        raise ValueError(f"invalid filter field name: {name!r}")
    return name


def _literal(value: Any) -> str:
    if isinstance(value, bool):  # before int: isinstance(True, int) is True
        return "true" if value else "false"
    if isinstance(value, (int, float)):
        return repr(value)
    if isinstance(value, str):
        if "`" in value:
            raise ValueError("filter string values may not contain a backtick")
        return f"`{value}`"
    raise ValueError(f"unsupported filter value type: {type(value).__name__}")


def _list(values: Any) -> str:
    if not isinstance(values, list) or not values:
        raise ValueError("$in / $nin need a non-empty list")
    return "[" + ", ".join(_literal(v) for v in values) + "]"


def _field_clause(field: str, cond: Any) -> str:
    if isinstance(cond, list):
        return f"{field}:={_list(cond)}"
    if not isinstance(cond, dict):
        return f"{field}:={_literal(cond)}"
    parts: list[str] = []
    for op, value in cond.items():
        if op in _COMPARE:
            parts.append(f"{field}{_COMPARE[op]}{_literal(value)}")
        elif op == "$in":
            parts.append(f"{field}:={_list(value)}")
        elif op == "$nin":
            parts.append(f"{field}:!={_list(value)}")
        else:
            raise ValueError(f"unknown or inexpressible filter operator for Typesense: {op!r}")
    if not parts:
        raise ValueError(f"empty condition for field {field!r}")
    return " && ".join(parts)


def compile_filter(spec: Any) -> str | None:
    """Return the ``filter_by`` string for ``spec`` (None for no filter)."""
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
            joiner = " && " if key == "$and" else " || "
            clauses.append("(" + joiner.join(f"({c})" for c in inner) + ")")
        elif key.startswith("$"):
            raise ValueError(f"unknown or inexpressible filter operator for Typesense: {key!r}")
        else:
            clauses.append(_field_clause(_field(key), value))
    return " && ".join(clauses) or None


__all__ = ["compile_filter"]
