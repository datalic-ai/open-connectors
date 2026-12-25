"""Tests for MongoDBConnector.analyze_column — native $facet aggregation.

MongoDB does NOT use BaseSQLColumnStatsMixin — it speaks aggregation
pipelines, not SQL. Each driver implements analyze_column natively.

Tests use a stubbed motor collection since spinning up MongoDB in CI is
heavy. Integration tests should follow in the repo's docker-compose
integration suite.
"""

from __future__ import annotations

import asyncio
from typing import Any

import pytest

from datalic_mongodb import MongoDBConnector


def _run(coro):
    return asyncio.new_event_loop().run_until_complete(coro)


class _StubCursor:
    """Mimics motor's aggregate cursor."""

    def __init__(self, docs: list[dict[str, Any]]):
        self._docs = docs

    async def to_list(self, n: int):
        return list(self._docs[:n])


class _StubCollection:
    """Mimics motor's AsyncIOMotorCollection — just the subset we need."""

    def __init__(self, sample_doc: dict | None, facet_result: dict):
        self._sample_doc = sample_doc
        self._facet_result = facet_result
        self.aggregate_calls: list[list[dict]] = []
        self.find_one_queries: list[dict] = []

    async def find_one(self, query, projection=None):
        self.find_one_queries.append(query)
        return self._sample_doc

    def aggregate(self, pipeline):
        self.aggregate_calls.append(pipeline)
        return _StubCursor([self._facet_result]) if self._facet_result else _StubCursor([])


class _StubDB:
    def __init__(self, collections: dict[str, _StubCollection]):
        self._collections = collections

    def __getitem__(self, name):
        return self._collections[name]


def _make_connector(
    sample_doc: dict | None,
    facet_result: dict,
    collection_name: str = "orders",
):
    c = MongoDBConnector({"database": "testdb"})
    stub_coll = _StubCollection(sample_doc, facet_result)
    # The real ``_db`` property reads ``self._client[self._db_name]`` —
    # a dict-shaped client keyed by database name satisfies it without
    # touching the class. (An earlier version replaced the property on
    # ``c.__class__``, which silently rewired ``MongoDBConnector._db``
    # for every test that ran after this module — dozens of unrelated
    # tests failed with stub KeyErrors/AttributeErrors when the whole
    # suite ran, while each file passed alone.)
    c._client = {"testdb": _StubDB({collection_name: stub_coll})}
    return c, stub_coll


# ---------------------------------------------------------------------
# Happy path — numeric field
# ---------------------------------------------------------------------


def test_analyze_column_numeric_envelope():
    coll_facet = {
        "core": [{
            "row_count": 1000,
            "non_null_count": 950,
            "min_val": 1.5,
            "max_val": 99.9,
            "avg_val": 42.3,
            "stddev_val": 15.7,
        }],
        "distinct": [{"distinct_count": 40}],
        "topN": [
            {"_id": 42.3, "count": 30},
            {"_id": 19.99, "count": 25},
        ],
    }
    c, stub_coll = _make_connector(
        sample_doc={"amount": 42.3}, facet_result=coll_facet,
    )
    env = _run(c.analyze_column(table="orders", column="amount"))

    assert env["row_count"] == 1000
    assert env["non_null_count"] == 950
    assert env["null_count"] == 50
    assert env["null_rate"] == pytest.approx(0.05)
    assert env["distinct_count"] == 40
    assert env["inferred_type"] == "numeric"
    assert env["schema_type"] == "double"
    assert env["mean"] == 42.3
    assert env["stddev"] == 15.7
    assert env["top_values"] == [
        {"value": 42.3, "count": 30},
        {"value": 19.99, "count": 25},
    ]


def test_analyze_column_categorical_no_numeric_aggs_emitted():
    """The $group stage must NOT include $avg / $stdDevSamp when the
    field is non-numeric. Verified by inspecting the emitted pipeline."""
    coll_facet = {
        "core": [{
            "row_count": 100, "non_null_count": 100,
            "min_val": "a", "max_val": "z",
        }],
        "distinct": [{"distinct_count": 5}],
        "topN": [{"_id": "delivered", "count": 50}],
    }
    c, stub_coll = _make_connector(
        sample_doc={"status": "delivered"}, facet_result=coll_facet,
    )
    _run(c.analyze_column(table="orders", column="status"))

    assert len(stub_coll.aggregate_calls) == 1
    pipeline = stub_coll.aggregate_calls[0]
    # Last stage is $facet
    facet_stage = pipeline[-1]["$facet"]
    core_group = facet_stage["core"][0]["$group"]
    assert "avg_val" not in core_group
    assert "stddev_val" not in core_group
    # But min_val / max_val / row_count are present
    assert "min_val" in core_group
    assert "row_count" in core_group


# ---------------------------------------------------------------------
# Nested field paths — `address.city`
# ---------------------------------------------------------------------


def test_nested_field_path():
    coll_facet = {
        "core": [{
            "row_count": 50, "non_null_count": 45,
            "min_val": "Amsterdam", "max_val": "Zurich",
        }],
        "distinct": [{"distinct_count": 20}],
        "topN": [{"_id": "London", "count": 8}],
    }
    # Sample doc has nested address.city
    c, stub_coll = _make_connector(
        sample_doc={"address": {"city": "London", "country": "UK"}},
        facet_result=coll_facet,
        collection_name="users",
    )
    env = _run(c.analyze_column(table="users", column="address.city"))

    assert env["inferred_type"] == "string"
    # The pipeline must use $address.city as the field ref
    pipeline = stub_coll.aggregate_calls[0]
    facet = pipeline[-1]["$facet"]
    # Quick spot-check — the field_ref appears as '$address.city' in
    # at least one stage (the core $group)
    pipeline_str = str(pipeline)
    assert "$address.city" in pipeline_str


# ---------------------------------------------------------------------
# where_clause JSON parsing
# ---------------------------------------------------------------------


def test_where_clause_applied_as_match_stage():
    coll_facet = {
        "core": [{
            "row_count": 10, "non_null_count": 10,
            "min_val": "a", "max_val": "c",
        }],
        "distinct": [{"distinct_count": 3}],
        "topN": [{"_id": "a", "count": 5}],
    }
    c, stub_coll = _make_connector(
        sample_doc={"status": "a"}, facet_result=coll_facet,
    )
    _run(c.analyze_column(
        table="orders",
        column="status",
        where_clause='{"status": "active"}',
    ))
    pipeline = stub_coll.aggregate_calls[0]
    # First stage is $match when where_clause is present
    assert pipeline[0] == {"$match": {"status": "active"}}


def test_invalid_where_clause_json_raises_clear_error():
    c, _ = _make_connector(
        sample_doc={"status": "x"},
        facet_result={
            "core": [],
            "distinct": [],
            "topN": [],
        },
    )
    with pytest.raises(ValueError, match="valid JSON"):
        _run(c.analyze_column(
            table="orders",
            column="status",
            where_clause="this is not json",
        ))


def test_where_clause_non_object_raises():
    c, _ = _make_connector(
        sample_doc={"status": "x"},
        facet_result={"core": [], "distinct": [], "topN": []},
    )
    with pytest.raises(ValueError, match="JSON object"):
        _run(c.analyze_column(
            table="orders",
            column="status",
            where_clause='["not", "an", "object"]',
        ))


# ---------------------------------------------------------------------
# Validation at edges
# ---------------------------------------------------------------------


def test_empty_collection_name_rejected():
    c = MongoDBConnector({"database": "testdb"})
    with pytest.raises(ValueError, match="collection name"):
        _run(c.analyze_column(table="", column="x"))


def test_system_collection_rejected():
    c = MongoDBConnector({"database": "testdb"})
    with pytest.raises(ValueError, match="collection name"):
        _run(c.analyze_column(table="system.profile", column="x"))


def test_empty_field_path_rejected():
    c = MongoDBConnector({"database": "testdb"})
    with pytest.raises(ValueError, match="field path"):
        _run(c.analyze_column(table="orders", column=""))


def test_top_n_bounds():
    c = MongoDBConnector({"database": "testdb"})
    with pytest.raises(ValueError, match="top_n"):
        _run(c.analyze_column(table="t", column="c", top_n=0))
    with pytest.raises(ValueError, match="top_n"):
        _run(c.analyze_column(table="t", column="c", top_n=500))


# ---------------------------------------------------------------------
# Empty collection returns an honest envelope, not a crash
# ---------------------------------------------------------------------


def test_empty_collection_yields_zero_envelope():
    # No sample doc, empty facet result
    c, _ = _make_connector(
        sample_doc=None,
        facet_result={"core": [], "distinct": [], "topN": []},
    )
    env = _run(c.analyze_column(table="orders", column="amount"))
    assert env["row_count"] == 0
    assert env["null_count"] == 0
    assert env["distinct_count"] == 0
    assert env["inferred_type"] == "unknown"
    assert env["mean"] is None


# ---------------------------------------------------------------------
# High-cardinality skipped-reason reported
# ---------------------------------------------------------------------


def test_high_cardinality_reported_in_reason():
    coll_facet = {
        "core": [{
            "row_count": 100_000, "non_null_count": 99_500,
            "min_val": "a", "max_val": "z",
        }],
        "distinct": [{"distinct_count": 50_000}],  # >> top_n*10
        "topN": [{"_id": "a@a", "count": 1}],
    }
    c, _ = _make_connector(
        sample_doc={"email": "a@a"}, facet_result=coll_facet,
        collection_name="users",
    )
    env = _run(c.analyze_column(table="users", column="email", top_n=10))
    assert "high cardinality" in env["top_values_skipped_reason"]
