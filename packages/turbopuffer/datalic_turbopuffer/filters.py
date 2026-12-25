"""Compile the structured metadata-filter dict into a turbopuffer filter tree.

Same structured shape as the other vector drivers:
``{"<attr>": <scalar>}``, ``{"<attr>": [<v>, ...]}`` (any of),
``{"<attr>": {"$eq"|"$ne"|"$gt"|"$gte"|"$lt"|"$lte": <v>}}``,
``{"<attr>": {"$in"|"$nin": [...]}}``, ``{"<attr>": {"$exists": bool}}``,
``{"$and": [...]}``, ``{"$or": [...]}``, ``{"$not": {...}}``.
Output: ``["And", [[attr, "Eq", v], ...]]`` (or a single clause). Unknown
operators raise. ``$exists`` uses turbopuffer's null comparison
(``NotEq null`` / ``Eq null``).
"""

from __future__ import annotations

from typing import Any

_OPS = {"$eq": "Eq", "$ne": "NotEq", "$gt": "Gt", "$gte": "Gte", "$lt": "Lt", "$lte": "Lte",
        "$in": "In", "$nin": "NotIn"}


def _value(value: Any) -> Any:
    if isinstance(value, bool) or value is None or isinstance(value, (int, float, str)):
        return value
    if isinstance(value, list):
        return [_value(v) for v in value]
    raise ValueError(f"unsupported filter value type: {type(value).__name__}")


def _attr_clauses(attr: str, cond: Any) -> list[list[Any]]:
    if not isinstance(attr, str) or not attr or attr.startswith("$"):
        raise ValueError(f"invalid filter attribute: {attr!r}")
    if isinstance(cond, list):
        if not cond:
            raise ValueError("a list filter needs at least one value")
        return [[attr, "In", _value(cond)]]
    if not isinstance(cond, dict):
        return [[attr, "Eq", _value(cond)]]
    out = []
    for op, value in cond.items():
        if op in _OPS:
            if op in ("$in", "$nin") and (not isinstance(value, list) or not value):
                raise ValueError("$in / $nin need a non-empty list")
            out.append([attr, _OPS[op], _value(value)])
        elif op == "$exists":
            out.append([attr, "NotEq" if value else "Eq", None])
        else:
            raise ValueError(f"unknown filter operator: {op!r}")
    if not out:
        raise ValueError(f"empty condition for attribute {attr!r}")
    return out


def _clauses(spec: dict[str, Any]) -> list[list[Any]]:
    clauses: list[list[Any]] = []
    for key, value in spec.items():
        if key in ("$and", "$or"):
            if not isinstance(value, list) or not value:
                raise ValueError(f"{key} needs a non-empty list of filters")
            inner = [compile_filter(v) for v in value]
            clauses.append(["And" if key == "$and" else "Or", [c for c in inner if c]])
        elif key == "$not":
            inner_f = compile_filter(value)
            if not inner_f:
                raise ValueError("$not needs a non-empty filter")
            clauses.append(["Not", inner_f])
        elif key.startswith("$"):
            raise ValueError(f"unknown filter operator: {key!r}")
        else:
            clauses.extend(_attr_clauses(key, value))
    return clauses


def compile_filter(spec: Any) -> list[Any] | None:
    """Return the turbopuffer filter for ``spec`` (None for no filter)."""
    if spec is None:
        return None
    if not isinstance(spec, dict):
        raise ValueError(f"filter must be a dict, got {type(spec).__name__}")
    clauses = _clauses(spec)
    if not clauses:
        return None
    return clauses[0] if len(clauses) == 1 else ["And", clauses]


__all__ = ["compile_filter"]
