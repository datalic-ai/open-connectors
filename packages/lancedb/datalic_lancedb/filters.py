"""Compile the structured metadata-filter dict into a LanceDB ``where`` predicate.

Same structured shape as the other vector drivers:
``{"<column>": <scalar>}``, ``{"<column>": [<v>, ...]}`` (any of),
``{"<column>": {"$eq"|"$ne"|"$gt"|"$gte"|"$lt"|"$lte": <v>}}``,
``{"<column>": {"$in"|"$nin": [...]}}``, ``{"<column>": {"$exists": bool}}``,
``{"$and": [...]}``, ``{"$or": [...]}``, ``{"$not": {...}}``.
Output is a DataFusion SQL predicate (single-quoted strings, ``IS [NOT] NULL``).
Unknown operators raise.
"""

from __future__ import annotations

import re
from typing import Any

_COLUMN_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_COMPARE = {"$eq": "=", "$ne": "!=", "$gt": ">", "$gte": ">=", "$lt": "<", "$lte": "<="}


def _column(name: Any) -> str:
    if not isinstance(name, str) or not _COLUMN_RE.match(name):
        raise ValueError(f"invalid filter column name: {name!r}")
    return name


def _literal(value: Any) -> str:
    if isinstance(value, bool):  # before int: isinstance(True, int) is True
        return "TRUE" if value else "FALSE"
    if isinstance(value, (int, float)):
        return repr(value)
    if isinstance(value, str):
        return "'" + value.replace("'", "''") + "'"
    raise ValueError(f"unsupported filter value type: {type(value).__name__}")


def _list(values: Any) -> str:
    if not isinstance(values, list) or not values:
        raise ValueError("$in / $nin need a non-empty list")
    return "(" + ", ".join(_literal(v) for v in values) + ")"


def _column_clause(col: str, cond: Any) -> str:
    if isinstance(cond, list):
        return f"{col} IN {_list(cond)}"
    if not isinstance(cond, dict):
        return f"{col} = {_literal(cond)}"
    parts: list[str] = []
    for op, value in cond.items():
        if op in _COMPARE:
            parts.append(f"{col} {_COMPARE[op]} {_literal(value)}")
        elif op == "$in":
            parts.append(f"{col} IN {_list(value)}")
        elif op == "$nin":
            parts.append(f"{col} NOT IN {_list(value)}")
        elif op == "$exists":
            parts.append(f"{col} IS NOT NULL" if value else f"{col} IS NULL")
        else:
            raise ValueError(f"unknown filter operator: {op!r}")
    if not parts:
        raise ValueError(f"empty condition for column {col!r}")
    return " AND ".join(parts)


def compile_filter(spec: Any) -> str | None:
    """Return the predicate for ``spec`` (None for no filter)."""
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
            joiner = " AND " if key == "$and" else " OR "
            clauses.append("(" + joiner.join(f"({c})" for c in inner) + ")")
        elif key == "$not":
            inner_clause = compile_filter(value)
            if not inner_clause:
                raise ValueError("$not needs a non-empty filter")
            clauses.append(f"NOT ({inner_clause})")
        elif key.startswith("$"):
            raise ValueError(f"unknown filter operator: {key!r}")
        else:
            clauses.append(_column_clause(_column(key), value))
    return " AND ".join(clauses) or None


__all__ = ["compile_filter"]
