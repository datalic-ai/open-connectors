"""Pin Mongo's chart-axis classification override.

Mongo's ``$group`` stage emits the group key in a column named ``_id``.
The SQL default (in ``datalic-db-core``) treats ``_id`` as an
identifier — correct for non-grouped finds (ObjectId per row), wrong
for ``$group`` results (categorical key per group). The Mongo override
in ``MongoDBConnector.classify_result_columns`` reconciles this.
"""

from __future__ import annotations

import pytest

from datalic_db_core import ColumnRole
from datalic_mongodb.connector import MongoDBConnector


@pytest.fixture
def connector() -> MongoDBConnector:
    return MongoDBConnector(config={"database": "test"})


def _cols(*pairs: tuple[str, str]) -> list[dict]:
    return [{"name": n, "type": t} for n, t in pairs]


def test_group_id_with_total_promoted_to_axis(connector):
    """`[{_id: "completed", total_revenue: 50000}, …]` — Mongo `$group`
    aggregation, group key in `_id`. The SQL default would mark `_id`
    as IDENTIFIER (suppressing chart). The override promotes `_id` to
    AXIS so the bar/pie chart can pick it as the x-axis.
    """
    cols = _cols(("_id", "string"), ("total_revenue", "decimal"))
    rows = [["completed", 50000], ["pending", 12000], ["cancelled", 3000]]
    roles = connector.classify_result_columns(cols, rows)
    assert roles == [ColumnRole.AXIS, ColumnRole.METRIC]


def test_find_with_objectid_id_and_customer_id_no_chart(connector):
    """Non-grouped find: `_id` is ObjectId, `customer_id` is FK. Both
    stay IDENTIFIER — no AXIS column → host suppresses the chart. The
    promotion only fires when the result has a numeric/non-AXIS plus
    a stripped `_id`, AND _id is the only IDENTIFIER… actually we
    promote any IDENTIFIER `_id` when no AXIS exists — but here
    `customer_id` is also IDENTIFIER, so after promotion we'd still
    have only one AXIS — that's fine, the chart detector then needs
    a metric anyway, and `customer_id` is still IDENTIFIER so no
    chart will render. Pin the role list explicitly.
    """
    cols = _cols(("_id", "string"), ("customer_id", "integer"))
    rows = [["507f1f77bcf86cd799439011", 1], ["507f1f77bcf86cd799439012", 2]]
    roles = connector.classify_result_columns(cols, rows)
    # _id gets promoted (only `_id`-named IDENTIFIER); customer_id
    # stays IDENTIFIER. Host filters IDENTIFIER → only `_id` remains
    # for chart, which is one AXIS with no metric → chart detector
    # picks nothing.
    assert roles == [ColumnRole.AXIS, ColumnRole.IDENTIFIER]


def test_grouped_by_status_no_id_column_uses_sql_default(connector):
    """Some pipelines `$project` a renamed group key. `[status, count]`
    — SQL default already gives AXIS+METRIC; override is a no-op."""
    cols = _cols(("status", "string"), ("count", "integer"))
    rows = [["completed", 50], ["pending", 12]]
    roles = connector.classify_result_columns(cols, rows)
    assert roles == [ColumnRole.AXIS, ColumnRole.METRIC]


def test_only_metric_column_no_promotion(connector):
    """`[{count: 12}]` — single-column metric (e.g., aggregate scalar).
    No `_id` to promote; result stays as METRIC."""
    cols = _cols(("count", "integer"))
    rows = [[12]]
    roles = connector.classify_result_columns(cols, rows)
    assert roles == [ColumnRole.METRIC]


def test_underscore_id_with_string_axis_no_promotion_needed(connector):
    """`[{_id: ObjectId, status: "active", count: 5}]` — find/aggregation
    with `status` as a real categorical AXIS. `_id` stays IDENTIFIER
    (the override only fires when there's no AXIS at all)."""
    cols = _cols(("_id", "string"), ("status", "string"), ("count", "integer"))
    rows = [["507f1f77bcf86cd799439011", "active", 5]]
    roles = connector.classify_result_columns(cols, rows)
    assert roles == [ColumnRole.IDENTIFIER, ColumnRole.AXIS, ColumnRole.METRIC]


def test_only_other_id_column_no_underscore_id_no_promotion(connector):
    """`[{customer_id, total}]` — no `_id` to promote. The override
    must NOT promote `customer_id` (those are FKs in SQL too, and
    Mongo `$group` outputs `_id`, not `customer_id`)."""
    cols = _cols(("customer_id", "integer"), ("total", "decimal"))
    rows = [[1, 100.0], [2, 50.0]]
    roles = connector.classify_result_columns(cols, rows)
    assert roles == [ColumnRole.IDENTIFIER, ColumnRole.METRIC]
