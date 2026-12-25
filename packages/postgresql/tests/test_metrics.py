"""PostgreSQL SupportsMetricCompilation — a structured metric → native SQL.

No live DB: ``compile_metric`` is a pure SQL builder, so these tests assert on
the emitted statement. The same structured metric that the Mongo driver compiles
to a ``$group`` pipeline compiles here to a ``SELECT … JOIN … GROUP BY`` —
proving one metric definition is dialect-portable.
"""

import pytest

from datalic_db_core import (
    Dimension,
    JoinEdge,
    Measure,
    SupportsMetricCompilation,
)
from datalic_postgresql.connector import PostgreSQLConnector


def _connector() -> PostgreSQLConnector:
    return PostgreSQLConnector({"schema": "public"})


def test_connector_satisfies_the_protocol():
    assert isinstance(_connector(), SupportsMetricCompilation)


def test_metric_with_join_compiles_to_select_join_group_by():
    # Revenue = SUM(orders.total_amount), sliced by customers.region, joined
    # orders.customer_id -> customers.id.
    sql = _connector().compile_metric(
        measure=Measure(aggregation="sum", table="orders", column="total_amount"),
        dimensions=[Dimension(table="customers", column="region")],
        joins=[JoinEdge("orders", "customer_id", "customers", "id")],
        name="revenue",
    )
    assert sql == (
        'SELECT "customers"."region", SUM("orders"."total_amount") AS "revenue" '
        'FROM "orders" '
        'JOIN "customers" ON "orders"."customer_id" = "customers"."id" '
        'GROUP BY "customers"."region"'
    )


def test_measure_only_metric_has_no_group_by():
    sql = _connector().compile_metric(
        measure=Measure(aggregation="count", table="orders", column="id"),
        name="order_count",
    )
    assert sql == 'SELECT COUNT("orders"."id") AS "order_count" FROM "orders"'
    assert "GROUP BY" not in sql


def test_alias_defaults_from_measure_when_unnamed():
    sql = _connector().compile_metric(
        measure=Measure(aggregation="avg", table="orders", column="total_amount"),
    )
    assert 'AVG("orders"."total_amount") AS "avg_total_amount"' in sql


def test_time_grain_dimension_uses_date_trunc():
    sql = _connector().compile_metric(
        measure=Measure(aggregation="sum", table="orders", column="total_amount"),
        dimensions=[Dimension(table="orders", column="created_at", time_grain="month")],
        name="revenue",
    )
    assert 'date_trunc(\'month\', "orders"."created_at")' in sql
    # the grouped expression is repeated in GROUP BY
    assert sql.endswith('GROUP BY date_trunc(\'month\', "orders"."created_at")')


def test_all_aggregations_map_to_sql_functions():
    expected = {"sum": "SUM", "avg": "AVG", "count": "COUNT", "min": "MIN", "max": "MAX"}
    for token, fn in expected.items():
        sql = _connector().compile_metric(
            measure=Measure(aggregation=token, table="orders", column="total_amount"),
        )
        assert f'{fn}("orders"."total_amount")' in sql


def test_multiple_dimensions_all_appear_in_select_and_group_by():
    sql = _connector().compile_metric(
        measure=Measure(aggregation="sum", table="orders", column="total_amount"),
        dimensions=[
            Dimension(table="customers", column="region"),
            Dimension(table="products", column="category"),
        ],
        joins=[
            JoinEdge("orders", "customer_id", "customers", "id"),
            JoinEdge("orders", "product_id", "products", "id"),
        ],
        name="revenue",
    )
    assert '"customers"."region"' in sql
    assert '"products"."category"' in sql
    assert 'JOIN "customers" ON "orders"."customer_id" = "customers"."id"' in sql
    assert 'JOIN "products" ON "orders"."product_id" = "products"."id"' in sql
    assert 'GROUP BY "customers"."region", "products"."category"' in sql


def test_unknown_aggregation_raises_before_any_sql():
    # Measure itself rejects an unknown token at construction (fail-closed).
    with pytest.raises(ValueError, match="unknown aggregation"):
        _connector().compile_metric(
            measure=Measure(aggregation="median", table="orders", column="total_amount"),
        )
