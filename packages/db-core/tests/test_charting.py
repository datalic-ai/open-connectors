"""Pin the SQL-default chart-axis classification.

These tests are the contract that every per-DB connector either
inherits as-is (SQL family) or overrides (Mongo / Neo4j / ES / DDB).
"""

from __future__ import annotations

from datalic_db_core import ColumnRole, classify_result_columns_sql


def _cols(*pairs: tuple[str, str]) -> list[dict]:
    return [{"name": n, "type": t} for n, t in pairs]


def test_id_columns_are_identifier():
    """`id` / `_id` / `*_id` are identifiers regardless of declared type."""
    cols = _cols(
        ("id", "integer"),
        ("_id", "string"),
        ("customer_id", "bigint"),
        ("order_id", "uuid"),
    )
    roles = classify_result_columns_sql(cols, rows=[])
    assert roles == [
        ColumnRole.IDENTIFIER,
        ColumnRole.IDENTIFIER,
        ColumnRole.IDENTIFIER,
        ColumnRole.IDENTIFIER,
    ]


def test_numeric_non_id_columns_are_metric():
    """Numeric type tokens → METRIC."""
    cols = _cols(
        ("revenue", "decimal"),
        ("count", "integer"),
        ("price", "float"),
        ("size_bytes", "bigint"),
    )
    roles = classify_result_columns_sql(cols, rows=[])
    assert all(r is ColumnRole.METRIC for r in roles), roles


def test_string_and_date_columns_are_axis():
    """Anything not numeric and not an ID name → AXIS (chart x-axis candidate).

    Chart-detection then picks the actual axis based on cardinality + type.
    """
    cols = _cols(
        ("status", "string"),
        ("country", "string"),
        ("created_at", "timestamp"),
        ("birthday", "date"),
        ("is_active", "boolean"),
    )
    roles = classify_result_columns_sql(cols, rows=[])
    assert roles == [
        ColumnRole.AXIS,
        ColumnRole.AXIS,
        ColumnRole.AXIS,
        ColumnRole.AXIS,
        ColumnRole.AXIS,
    ]


def test_grouped_sql_result_keeps_grouping_column_as_axis():
    """SQL `GROUP BY status` produces `[status, total]` — categorical axis
    + numeric metric. Drives bar/pie chart picking downstream."""
    cols = _cols(("status", "string"), ("total_revenue", "decimal"))
    roles = classify_result_columns_sql(cols, rows=[])
    assert roles == [ColumnRole.AXIS, ColumnRole.METRIC]


def test_grouped_sql_with_numeric_fk_excludes_fk_from_chart():
    """`SELECT customer_id, SUM(amount) GROUP BY customer_id` — the FK
    is still classified IDENTIFIER even though the user grouped on it.
    Conservative default; if the host wants to chart by customer_id
    anyway, the connector can override (none currently do)."""
    cols = _cols(("customer_id", "integer"), ("total", "decimal"))
    roles = classify_result_columns_sql(cols, rows=[])
    assert roles == [ColumnRole.IDENTIFIER, ColumnRole.METRIC]


def test_unknown_type_token_falls_back_to_axis():
    """Type tokens we don't recognise (`json`, `array`, `binary`, empty)
    default to AXIS. Chart-detection's value-sniffing handles it."""
    cols = _cols(
        ("payload", "json"),
        ("tags", "array"),
        ("blob", "binary"),
        ("mystery", ""),
    )
    roles = classify_result_columns_sql(cols, rows=[])
    assert all(r is ColumnRole.AXIS for r in roles), roles


def test_columns_can_be_attr_objects_not_just_dicts():
    """The classifier accepts both dict-shaped columns and objects with
    .name / .type attributes — connectors return ColumnInfo objects in
    some paths, dicts in others."""

    class _Col:
        def __init__(self, name: str, type_: str) -> None:
            self.name = name
            self.type = type_

    cols = [_Col("status", "string"), _Col("total", "decimal"), _Col("id", "integer")]
    roles = classify_result_columns_sql(cols, rows=[])
    assert roles == [ColumnRole.AXIS, ColumnRole.METRIC, ColumnRole.IDENTIFIER]


def test_role_serialises_as_string():
    """ColumnRole is `str`-valued for trivial JSON serialisation."""
    assert ColumnRole.AXIS == "axis"
    assert ColumnRole.METRIC == "metric"
    assert ColumnRole.IDENTIFIER == "identifier"
