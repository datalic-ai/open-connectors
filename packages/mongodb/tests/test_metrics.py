"""MongoDB SupportsMetricCompilation — a structured metric → native pipeline.

No live DB: ``compile_metric`` is a pure pipeline builder, so these tests assert
on the emitted aggregation pipeline. The SAME structured metric the Postgres
driver compiles to ``SELECT … JOIN … GROUP BY`` compiles here to a
``$lookup`` + ``$group`` pipeline — proving one metric definition is
dialect-portable across a SQL and a non-SQL store.
"""

import pytest

from datalic_db_core import (
    Dimension,
    JoinEdge,
    Measure,
    SupportsMetricCompilation,
)
from datalic_mongodb.connector import MongoDBConnector


def _connector() -> MongoDBConnector:
    return MongoDBConnector({"database": "analytics"})


def test_connector_satisfies_the_protocol():
    assert isinstance(_connector(), SupportsMetricCompilation)


def test_metric_with_join_compiles_to_lookup_and_group():
    # The SAME metric as the Postgres test: revenue = SUM(orders.total_amount),
    # sliced by customers.region, joined orders.customer_id -> customers.id.
    pipeline = _connector().compile_metric(
        measure=Measure(aggregation="sum", table="orders", column="total_amount"),
        dimensions=[Dimension(table="customers", column="region")],
        joins=[JoinEdge("orders", "customer_id", "customers", "id")],
        name="revenue",
    )
    assert pipeline == [
        {
            "$lookup": {
                "from": "customers",
                "localField": "customer_id",
                "foreignField": "id",
                "as": "customers",
            }
        },
        {"$unwind": {"path": "$customers", "preserveNullAndEmptyArrays": True}},
        {
            "$group": {
                "_id": {"region": "$customers.region"},
                "revenue": {"$sum": "$total_amount"},
            }
        },
    ]


def test_measure_only_metric_groups_with_null_id():
    pipeline = _connector().compile_metric(
        measure=Measure(aggregation="count", table="orders", column="id"),
        name="order_count",
    )
    # no joins, no dimensions -> single $group with a grand-total _id
    assert pipeline == [
        {"$group": {"_id": None, "order_count": {"$sum": 1}}}
    ]


def test_alias_defaults_from_measure_when_unnamed():
    pipeline = _connector().compile_metric(
        measure=Measure(aggregation="avg", table="orders", column="total_amount"),
    )
    group = pipeline[-1]["$group"]
    assert group["avg_total_amount"] == {"$avg": "$total_amount"}


def test_accumulator_mapping_for_every_aggregation():
    expected = {
        "sum": {"$sum": "$total_amount"},
        "avg": {"$avg": "$total_amount"},
        "min": {"$min": "$total_amount"},
        "max": {"$max": "$total_amount"},
    }
    for token, acc in expected.items():
        pipeline = _connector().compile_metric(
            measure=Measure(aggregation=token, table="orders", column="total_amount"),
        )
        assert pipeline[-1]["$group"][f"{token}_total_amount"] == acc
    # count is special: no field argument in Mongo
    count_pipe = _connector().compile_metric(
        measure=Measure(aggregation="count", table="orders", column="id"),
    )
    assert count_pipe[-1]["$group"]["count_id"] == {"$sum": 1}


def test_fact_dimension_is_bare_field_path():
    pipeline = _connector().compile_metric(
        measure=Measure(aggregation="sum", table="orders", column="total_amount"),
        dimensions=[Dimension(table="orders", column="status")],
        name="revenue",
    )
    # a dimension on the fact collection is addressed as a bare field, not a path
    assert pipeline[-1]["$group"]["_id"] == {"status": "$status"}


def test_time_grain_dimension_uses_date_trunc():
    pipeline = _connector().compile_metric(
        measure=Measure(aggregation="sum", table="orders", column="total_amount"),
        dimensions=[Dimension(table="orders", column="created_at", time_grain="month")],
        name="revenue",
    )
    assert pipeline[-1]["$group"]["_id"] == {
        "created_at": {"$dateTrunc": {"date": "$created_at", "unit": "month"}}
    }


def test_multiple_joins_produce_a_lookup_each():
    pipeline = _connector().compile_metric(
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
    lookups = [s["$lookup"]["from"] for s in pipeline if "$lookup" in s]
    assert lookups == ["customers", "products"]
    assert pipeline[-1]["$group"]["_id"] == {
        "region": "$customers.region",
        "category": "$products.category",
    }


def test_unknown_aggregation_raises_before_any_pipeline():
    with pytest.raises(ValueError, match="unknown aggregation"):
        _connector().compile_metric(
            measure=Measure(aggregation="median", table="orders", column="total_amount"),
        )
