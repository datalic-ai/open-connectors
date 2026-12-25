"""Structured metric model + compile port — shape, validation, fail-closed default.

datalic-db-core stays dialect-agnostic: it defines the structured metric input
(Measure / Dimension / JoinEdge), the aggregation vocabulary, and the compile
port whose default *raises* (native compilation lives in the per-DB driver).
These tests pin:

- the structured types validate their inputs (unknown aggregation raises — the
  exhaustive/fail-closed guarantee that keeps an invalid measure from reaching
  a driver);
- ``resolve_metric_request`` re-validates even hand-built inputs;
- the port's default ``compile_metric`` raises ``NotImplementedError`` pointing
  at the driver, and a class that overrides it satisfies the runtime protocol.
"""

import pytest

from datalic_db_core import (
    AGGREGATIONS,
    TIME_GRAINS,
    Dimension,
    JoinEdge,
    Measure,
    MetricCompilerPort,
    MetricRequest,
    SupportsMetricCompilation,
    resolve_metric_request,
)


# --- structured types validate -------------------------------------------------


def test_measure_accepts_every_known_aggregation():
    for agg in AGGREGATIONS:
        m = Measure(aggregation=agg, table="orders", column="total_amount")
        assert m.aggregation == agg


def test_measure_unknown_aggregation_raises():
    with pytest.raises(ValueError, match="unknown aggregation"):
        Measure(aggregation="median", table="orders", column="total_amount")


def test_measure_requires_table_and_column():
    with pytest.raises(ValueError):
        Measure(aggregation="sum", table="", column="total_amount")
    with pytest.raises(ValueError):
        Measure(aggregation="sum", table="orders", column="")


def test_measure_is_frozen():
    m = Measure(aggregation="sum", table="orders", column="total_amount")
    with pytest.raises(Exception):
        m.aggregation = "avg"  # type: ignore[misc]


def test_dimension_accepts_known_time_grain_and_none():
    assert Dimension(table="orders", column="created_at", time_grain=None).time_grain is None
    for grain in TIME_GRAINS:
        d = Dimension(table="orders", column="created_at", time_grain=grain)
        assert d.time_grain == grain


def test_dimension_unknown_time_grain_raises():
    with pytest.raises(ValueError, match="unknown time_grain"):
        Dimension(table="orders", column="created_at", time_grain="fortnight")


def test_join_edge_requires_all_four_endpoints():
    with pytest.raises(ValueError):
        JoinEdge(left_table="orders", left_column="customer_id", right_table="customers", right_column="")


# --- resolve_metric_request (the shared, dialect-agnostic gate) -----------------


def test_resolve_returns_normalized_request_with_tuples():
    req = resolve_metric_request(
        Measure(aggregation="sum", table="orders", column="total_amount"),
        dimensions=[Dimension(table="customers", column="region")],
        grain="month",
        joins=[JoinEdge("orders", "customer_id", "customers", "id")],
        name="revenue",
    )
    assert isinstance(req, MetricRequest)
    assert isinstance(req.dimensions, tuple)
    assert isinstance(req.joins, tuple)
    assert req.alias() == "revenue"


def test_resolve_alias_defaults_from_measure_when_unnamed():
    req = resolve_metric_request(
        Measure(aggregation="sum", table="orders", column="total_amount"),
    )
    assert req.alias() == "sum_total_amount"


def test_resolve_rejects_unknown_grain():
    with pytest.raises(ValueError, match="unknown grain"):
        resolve_metric_request(
            Measure(aggregation="sum", table="orders", column="total_amount"),
            grain="fortnight",
        )


# --- the port default is fail-closed -------------------------------------------


def test_port_default_compile_metric_raises_pointing_at_driver():
    port = MetricCompilerPort()
    with pytest.raises(NotImplementedError, match="per-DB driver"):
        port.compile_metric(Measure(aggregation="sum", table="orders", column="total_amount"))


def test_overriding_class_satisfies_runtime_protocol():
    class FakeCompiler(MetricCompilerPort):
        def compile_metric(self, measure, dimensions=(), grain=None, joins=(), name=None):
            return "compiled"

    assert isinstance(FakeCompiler(), SupportsMetricCompilation)
    assert FakeCompiler().compile_metric(Measure(aggregation="count", table="t", column="id")) == "compiled"


def test_bare_port_is_still_structurally_a_compiler():
    # It defines compile_metric (it just raises), so it satisfies the protocol
    # shape — the fail-loud default is what a forgetful driver inherits.
    assert isinstance(MetricCompilerPort(), SupportsMetricCompilation)
