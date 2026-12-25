"""Chart-axis classification primitives shared across per-DB connectors.

Decides which result columns are chart axes, which are metrics, and which
are identifiers (foreign keys, surrogate IDs, ObjectIds, …) to be hidden
from chart auto-detection. Lives here because every per-DB connector
already imports ``datalic_db_core``; non-SQL connectors override the
default in their own repo.

The caller consumes ``list[ColumnRole]`` and filters
``IDENTIFIER`` columns out of chart input. ``AXIS`` and ``METRIC`` are
both chartable; the chart-detection layer then picks the actual axes
from that filtered set.
"""

from __future__ import annotations

from enum import Enum
from typing import Any, List, Mapping, Sequence


class ColumnRole(str, Enum):
    """Per-column role in a query result, for chart-axis selection.

    ``str``-valued so it's trivially JSON-serialisable when emitted in
    diagnostic logs / debug envelopes.
    """

    AXIS = "axis"
    METRIC = "metric"
    IDENTIFIER = "identifier"


_NUMERIC_TYPE_TOKENS = frozenset({
    # ``datalic_db_core.type_map`` normalized vocabulary.
    "integer", "bigint", "decimal", "float", "number", "numeric",
    # SQL native aliases that survive un-normalised in some result paths.
    "int", "smallint", "tinyint", "real", "double", "long",
})


def _column_name(col: Any) -> str:
    if isinstance(col, Mapping):
        return str(col.get("name", "") or "")
    return str(getattr(col, "name", "") or "")


def _column_type_token(col: Any) -> str:
    if isinstance(col, Mapping):
        return str(col.get("type", "") or "").strip().lower()
    return str(getattr(col, "type", "") or "").strip().lower()


def _is_identifier_name(name: str) -> bool:
    n = name.strip().lower()
    return n == "id" or n == "_id" or n.endswith("_id")


def _is_numeric_token(token: str) -> bool:
    return token in _NUMERIC_TYPE_TOKENS


def classify_result_columns_sql(
    columns: Sequence[Any],
    rows: Sequence[Sequence[Any]],  # noqa: ARG001 — reserved for value-sniffing fallback
) -> List[ColumnRole]:
    """Default SQL-family classification.

    Rules:
      - Column name is exactly ``id`` / ``_id`` or ends with ``_id``
        → ``IDENTIFIER`` (FK / PK / surrogate key).
      - Column type token is in ``_NUMERIC_TYPE_TOKENS`` → ``METRIC``.
      - Everything else → ``AXIS`` (strings, dates, booleans, JSON,
        unknown — chart detection itself decides which is the x-axis
        based on cardinality + type).

    SQL-family connectors (Postgres / MySQL / Snowflake / BigQuery /
    Redshift / DuckDB / SQLite / SQL Server / Oracle / ClickHouse /
    Trino / Databricks / Presto / Athena) inherit this verbatim.

    The ``rows`` parameter is reserved for a future value-sniffing
    pass: e.g., a column declared ``unknown`` whose values all parse
    as floats should be ``METRIC``. v1 only consults declared types.
    """
    out: List[ColumnRole] = []
    for col in columns:
        name = _column_name(col)
        if _is_identifier_name(name):
            out.append(ColumnRole.IDENTIFIER)
            continue
        if _is_numeric_token(_column_type_token(col)):
            out.append(ColumnRole.METRIC)
            continue
        out.append(ColumnRole.AXIS)
    return out


__all__ = [
    "ColumnRole",
    "classify_result_columns_sql",
]
