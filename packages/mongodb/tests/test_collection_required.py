"""Regression: bare aggregation pipelines must not silently default
to ``list_tables()[0]``.

Field bug (2026-05-06): the agent ran a comprehensive revenue report
against a Mongo connection containing four collections (customers,
events, orders, products). It passed ``query=[{"$group": {"_id":
None, "total_revenue": {"$sum": "$total_usd"}, ...}}]`` — a bare
aggregation pipeline list with no collection. The connector fell
back to ``names[0]`` (alphabetically first → ``customers``), which
has no ``total_usd`` field, so every revenue computation returned 0.
The agent looped 6+ turns trying to "debug" data that was fine.

Fix: ``execute()`` rejects bare lists with a clear error pointing at
the wrapping shape ``{"collection": "orders", "pipeline": [...]}``.
``_execute_find`` similarly rejects find dicts without ``collection``.

This test pins the rejection — if a future refactor re-introduces the
silent fallback, the test fails before the PR lands.
"""

from __future__ import annotations

import asyncio

import pytest

from datalic_mongodb.connector import (
    MongoDBConnector,
    _MONGO_COLLECTION_REQUIRED_MSG,
)


def _run(coro):
    return asyncio.new_event_loop().run_until_complete(coro)


@pytest.fixture
def connector() -> MongoDBConnector:
    """Connector with no live client — only the dispatch path is
    exercised here. The error fires before any DB round-trip."""
    return MongoDBConnector({"database": "test"})


# ---------------------------------------------------------------------
# Bare list pipeline → reject
# ---------------------------------------------------------------------


def test_bare_pipeline_list_is_rejected(connector: MongoDBConnector):
    """The exact shape the field-bug agent sent."""
    pipeline = [
        {"$group": {"_id": None, "total_revenue": {"$sum": "$total_usd"}}},
    ]
    with pytest.raises(ValueError, match="must specify a collection"):
        _run(connector.execute(pipeline))


def test_bare_pipeline_list_error_names_wrapping_shape(
    connector: MongoDBConnector,
):
    """The error message has to teach the agent what to do next —
    naming both find and aggregate wrappings."""
    with pytest.raises(ValueError) as excinfo:
        _run(connector.execute([{"$match": {"x": 1}}]))
    msg = str(excinfo.value)
    assert "collection" in msg
    assert "pipeline" in msg
    assert "{\"$group\"" in msg or "$group" in msg


def test_bare_pipeline_list_via_string_is_also_rejected(
    connector: MongoDBConnector,
):
    """JSON-encoded bare list — same rule."""
    import json
    encoded = json.dumps([{"$match": {"status": "paid"}}])
    with pytest.raises(ValueError, match="must specify a collection"):
        _run(connector.execute(encoded))


# ---------------------------------------------------------------------
# Find dict without collection → reject
# ---------------------------------------------------------------------


def test_find_without_collection_is_rejected(connector: MongoDBConnector):
    """Historically ``_execute_find`` fell back to ``names[0]`` here too.
    Same fix — explicit error rather than silent wrong-collection."""
    with pytest.raises(ValueError, match="must specify a collection"):
        _run(connector.execute({"filter": {"status": "paid"}}))


def test_find_with_only_filter_is_rejected(connector: MongoDBConnector):
    """Filter without collection: still rejected."""
    with pytest.raises(ValueError, match="must specify a collection"):
        _run(connector.execute({"status": "paid"}))


# ---------------------------------------------------------------------
# Wrapping shapes are accepted (no exception raised on the dispatch
# path; the actual DB round-trip is not exercised in this fixture).
# ---------------------------------------------------------------------


def test_wrapping_aggregate_shape_passes_dispatch(monkeypatch):
    """``{collection, pipeline}`` reaches ``_execute_aggregation`` with
    the right collection. We monkeypatch the executor to capture the
    arguments without needing a live DB."""
    captured: dict = {}

    async def fake_aggregate(self, pipeline, max_rows, collection):
        captured["pipeline"] = pipeline
        captured["max_rows"] = max_rows
        captured["collection"] = collection
        return []

    monkeypatch.setattr(
        MongoDBConnector, "_execute_aggregation", fake_aggregate,
    )
    c = MongoDBConnector({"database": "test"})
    _run(c.execute({
        "collection": "orders",
        "pipeline": [{"$group": {"_id": None, "n": {"$sum": 1}}}],
    }))
    assert captured["collection"] == "orders"
    assert captured["pipeline"] == [
        {"$group": {"_id": None, "n": {"$sum": 1}}}
    ]


def test_wrapping_find_shape_passes_dispatch(monkeypatch):
    """``{collection, filter, ...}`` reaches ``_execute_find``."""
    captured: dict = {}

    async def fake_find(self, query, max_rows):
        captured["query"] = query
        captured["max_rows"] = max_rows
        return []

    monkeypatch.setattr(MongoDBConnector, "_execute_find", fake_find)
    c = MongoDBConnector({"database": "test"})
    _run(c.execute({
        "collection": "orders",
        "filter": {"status": "paid"},
    }))
    # _execute_find pops 'collection' from the dict before running.
    assert captured["query"].get("filter") == {"status": "paid"}


# ---------------------------------------------------------------------
# config-level fallback still works for find (legacy)
# ---------------------------------------------------------------------


def test_find_uses_config_collection_when_query_omits_it(monkeypatch):
    """When the connection config has a default collection, find may
    still omit it in the query. (Aggregation has no equivalent — the
    wrapping shape always carries it.)"""
    captured: dict = {}

    async def fake_find(self, query, max_rows):
        captured["query"] = query
        return []

    monkeypatch.setattr(MongoDBConnector, "_execute_find", fake_find)
    c = MongoDBConnector({"database": "test", "collection": "orders"})
    _run(c.execute({"filter": {"status": "paid"}}))
    # Reached the executor — no rejection.
    assert "filter" in captured["query"]


# ---------------------------------------------------------------------
# Pin the constant text — the error wording is part of the contract
# (agents read it to recover).
# ---------------------------------------------------------------------


def test_error_message_constant_includes_both_shapes():
    msg = _MONGO_COLLECTION_REQUIRED_MSG
    assert "Find:" in msg
    assert "Aggregate:" in msg
    assert "\"collection\":" in msg
    assert "\"pipeline\":" in msg
    assert "rejected" in msg.lower()
