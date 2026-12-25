"""Structured filter dict → Milvus boolean expression compiler.

Milvus filters reads with a boolean expression STRING (``topic == "storage"
and year >= 2024``). Composing that string from untrusted values is an
injection surface: a value containing a quote must never be able to change
the expression's shape. This module is the ONE place in the repo where
filter dicts become expression text, and it guarantees:

- **Field names are validated**, not quoted: only ``[A-Za-z_][A-Za-z0-9_]*``
  (Milvus's own field-naming rule) may appear on the left of a comparison.
  A key like ``topic == "x" or pk`` raises instead of being emitted.
- **String values are escaped literals**: backslashes and both quote kinds
  are backslash-escaped, newlines/tabs become ``\\n``/``\\t`` escapes, and
  any other control character is refused outright. A value can only ever be
  a value.
- **Numbers are real numbers**: ``bool`` is checked before ``int``
  (``isinstance(True, int)`` is True), and non-finite floats are refused —
  ``float("nan")`` has no expression literal.
- **Unknown operators raise** — never a silent fallback.

The accepted dict grammar (shared across the Datalic vector connectors —
the same shape the ``vector_search`` protocol's ``filter`` argument takes):

.. code-block:: python

    {"topic": "storage"}                        # equality
    {"year": {"$gte": 2024, "$lt": 2027}}        # range (ops AND together)
    {"topic": {"$in": ["storage", "caching"]}}   # membership
    {"title": {"$like": "compaction%"}}          # Milvus LIKE pattern
    {"$and": [ ... ]} / {"$or": [ ... ]}         # boolean combinators
    {"$not": { ... }}                            # negation

Multiple keys in one dict AND together. Operators: ``$eq``, ``$ne``,
``$gt``, ``$gte``, ``$lt``, ``$lte``, ``$in``, ``$nin``, ``$like``.
"""

from __future__ import annotations

import math
import re
from typing import Any

# Milvus field-naming rule: letters, digits, underscore; no leading digit.
_FIELD_NAME_RE = re.compile(r"[A-Za-z_][A-Za-z0-9_]{0,254}\Z")

# Comparison operators that take one scalar value.
_COMPARISON_OPS = {
    "$eq": "==",
    "$ne": "!=",
    "$gt": ">",
    "$gte": ">=",
    "$lt": "<",
    "$lte": "<=",
}

_VALID_OPS = tuple(_COMPARISON_OPS) + ("$in", "$nin", "$like")

# The only characters rewritten inside a string literal. Anything else
# below 0x20 (or DEL) is refused — there is no safe, readable escape for
# arbitrary control bytes in a Milvus expression.
_STRING_ESCAPES = {
    "\\": "\\\\",
    '"': '\\"',
    "'": "\\'",
    "\n": "\\n",
    "\t": "\\t",
    "\r": "\\r",
}


def validate_field_name(name: Any) -> str:
    """Return ``name`` when it is a legal Milvus field name; raise otherwise.

    This is what keeps a filter KEY from smuggling expression text — the
    left-hand side of every comparison is validated, never escaped.
    """
    if not isinstance(name, str) or _FIELD_NAME_RE.match(name) is None:
        raise ValueError(
            f"invalid Milvus field name in filter: {name!r} (letters, "
            f"digits and '_' only, must not start with a digit)"
        )
    return name


def compile_literal(value: Any) -> str:
    """Render one scalar value as a Milvus expression literal.

    bool before int (``isinstance(True, int)`` is True); strings are
    escaped so quotes and backslashes stay inside the literal; non-finite
    floats and non-scalar values raise.
    """
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, int):
        return str(value)
    if isinstance(value, float):
        if not math.isfinite(value):
            raise ValueError(
                f"non-finite float {value!r} has no Milvus expression literal"
            )
        return repr(value)
    if isinstance(value, str):
        out: list[str] = []
        for ch in value:
            escaped = _STRING_ESCAPES.get(ch)
            if escaped is not None:
                out.append(escaped)
            elif ord(ch) < 0x20 or ord(ch) == 0x7F:
                raise ValueError(
                    f"control character {ch!r} in filter value is refused — "
                    f"it cannot be safely embedded in a Milvus expression"
                )
            else:
                out.append(ch)
        return '"' + "".join(out) + '"'
    raise ValueError(
        f"filter value {value!r} ({type(value).__name__}) is not a Milvus "
        f"expression scalar (expected str, int, float, or bool)"
    )


def compile_filter(node: Any) -> str:
    """Compile a structured filter dict into a Milvus boolean expression.

    Raises ``ValueError`` on anything the grammar cannot express — a shape
    this compiler cannot prove safe is refused, never passed through.
    """
    if not isinstance(node, dict):
        raise ValueError(
            f"filter must be a dict (the structured filter grammar), got "
            f"{type(node).__name__}: {node!r}"
        )
    if not node:
        raise ValueError("empty filter dict {} — omit the filter instead")

    parts: list[str] = []
    for key, value in node.items():
        if key == "$and" or key == "$or":
            joiner = " and " if key == "$and" else " or "
            if not isinstance(value, list) or not value:
                raise ValueError(
                    f"{key} takes a non-empty list of filter clauses, got "
                    f"{value!r}"
                )
            parts.append(
                "(" + joiner.join(compile_filter(c) for c in value) + ")"
            )
        elif key == "$not":
            parts.append(f"not ({compile_filter(value)})")
        elif key.startswith("$"):
            raise ValueError(
                f"unknown filter combinator: {key!r} (expected $and, $or, "
                f"$not)"
            )
        else:
            parts.append(_compile_condition(key, value))

    if len(parts) == 1:
        return parts[0]
    return "(" + " and ".join(parts) + ")"


def _compile_condition(field: str, value: Any) -> str:
    """Compile one ``{field: value}`` / ``{field: {$op: v}}`` condition."""
    validate_field_name(field)

    if not isinstance(value, dict):
        return f"{field} == {compile_literal(value)}"

    if not value:
        raise ValueError(
            f"empty operator dict for field {field!r} — use a scalar for "
            f"equality or one of {', '.join(_VALID_OPS)}"
        )

    clauses: list[str] = []
    for op, operand in value.items():
        if op in _COMPARISON_OPS:
            clauses.append(
                f"{field} {_COMPARISON_OPS[op]} {compile_literal(operand)}"
            )
        elif op in ("$in", "$nin"):
            if not isinstance(operand, list) or not operand:
                raise ValueError(
                    f"{op} on field {field!r} takes a non-empty list, got "
                    f"{operand!r}"
                )
            rendered = ", ".join(compile_literal(v) for v in operand)
            membership = f"{field} in [{rendered}]"
            clauses.append(
                membership if op == "$in" else f"not ({membership})"
            )
        elif op == "$like":
            if not isinstance(operand, str):
                raise ValueError(
                    f"$like on field {field!r} takes a string pattern, got "
                    f"{operand!r}"
                )
            clauses.append(f"{field} like {compile_literal(operand)}")
        else:
            raise ValueError(
                f"unknown filter operator: {op!r} on field {field!r} "
                f"(expected one of {', '.join(_VALID_OPS)})"
            )

    if len(clauses) == 1:
        return clauses[0]
    return "(" + " and ".join(clauses) + ")"


def merge_expr_and(*exprs: str | None) -> str:
    """AND-join expression strings, parenthesizing each side.

    ``None`` / empty strings are skipped; the result is ``""`` when nothing
    survives. Parenthesizing both sides means a lower-precedence ``or`` in
    either expression can never widen past the other — the policy AND-merge
    relies on this.
    """
    survivors = [e for e in exprs if e]
    if not survivors:
        return ""
    if len(survivors) == 1:
        return survivors[0]
    return " and ".join(f"({e})" for e in survivors)
