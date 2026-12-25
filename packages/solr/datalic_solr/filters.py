"""Compile the structured metadata-filter dict into Solr filter queries (``fq``).

Same structured shape as the other vector drivers:
``{"<field>": <scalar>}``, ``{"<field>": [<v>, ...]}`` (any of),
``{"<field>": {"$eq"|"$ne"|"$gt"|"$gte"|"$lt"|"$lte": <v>}}``,
``{"<field>": {"$in"|"$nin": [...]}}``, ``{"<field>": {"$exists": bool}}``,
``{"$and": [...]}``, ``{"$or": [...]}``, ``{"$not": {...}}``.

Each top-level key becomes one ``fq`` string (Solr ANDs them and caches each).
Values are always quoted Lucene phrases or plain numbers, so a value can never
open a local-params block or change the query structure. Unknown operators
raise.
"""

from __future__ import annotations

import re
from typing import Any

_FIELD_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_.]*$")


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
        return '"' + value.replace("\\", "\\\\").replace('"', '\\"') + '"'
    raise ValueError(f"unsupported filter value type: {type(value).__name__}")


def _any_of(field: str, values: Any) -> str:
    if not isinstance(values, list) or not values:
        raise ValueError("$in / $nin need a non-empty list")
    return f"{field}:(" + " OR ".join(_literal(v) for v in values) + ")"


def _negate(clause: str) -> str:
    return f"(*:* -{clause})"


def _field_clause(field: str, cond: Any) -> str:
    if isinstance(cond, list):
        return _any_of(field, cond)
    if not isinstance(cond, dict):
        return f"{field}:{_literal(cond)}"
    parts: list[str] = []
    for op, value in cond.items():
        if op == "$eq":
            parts.append(f"{field}:{_literal(value)}")
        elif op == "$ne":
            parts.append(_negate(f"{field}:{_literal(value)}"))
        elif op == "$gt":
            parts.append(f"{field}:{{{_literal(value)} TO *]")
        elif op == "$gte":
            parts.append(f"{field}:[{_literal(value)} TO *]")
        elif op == "$lt":
            parts.append(f"{field}:[* TO {_literal(value)}}}")
        elif op == "$lte":
            parts.append(f"{field}:[* TO {_literal(value)}]")
        elif op == "$in":
            parts.append(_any_of(field, value))
        elif op == "$nin":
            parts.append(_negate(_any_of(field, value)))
        elif op == "$exists":
            parts.append(f"{field}:[* TO *]" if value else _negate(f"{field}:[* TO *]"))
        else:
            raise ValueError(f"unknown filter operator: {op!r}")
    if not parts:
        raise ValueError(f"empty condition for field {field!r}")
    return " AND ".join(f"({p})" for p in parts) if len(parts) > 1 else parts[0]


def _clause(key: str, value: Any) -> str:
    if key in ("$and", "$or"):
        if not isinstance(value, list) or not value:
            raise ValueError(f"{key} needs a non-empty list of filters")
        inner = [" AND ".join(f"({c})" for c in compile_filter(v)) for v in value]
        joiner = " AND " if key == "$and" else " OR "
        return "(" + joiner.join(f"({c})" for c in inner) + ")"
    if key == "$not":
        inner = compile_filter(value)
        if not inner:
            raise ValueError("$not needs a non-empty filter")
        return _negate("(" + " AND ".join(f"({c})" for c in inner) + ")")
    if key.startswith("$"):
        raise ValueError(f"unknown filter operator: {key!r}")
    return _field_clause(_field(key), value)


def compile_filter(spec: Any) -> list[str]:
    """Return the list of ``fq`` strings for ``spec`` (empty for no filter)."""
    if spec is None:
        return []
    if not isinstance(spec, dict):
        raise ValueError(f"filter must be a dict, got {type(spec).__name__}")
    return [_clause(k, v) for k, v in spec.items()]


__all__ = ["compile_filter"]
