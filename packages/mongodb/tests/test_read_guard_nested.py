"""Read-only checks walk the whole Mongo payload, not just top-level stages.

Symptom that motivated this: ``$merge`` / ``$out`` nested in
``$lookup.pipeline``, a ``$facet`` branch or ``$unionWith`` passed the
read-only check, as did ``$where`` inside ``$match`` and ``$function`` /
``$accumulator`` inside ``$expr`` or ``$group`` — the check only looked at
each top-level stage's name, and the find path only at a top-level
``$where`` key.
"""

from __future__ import annotations

import asyncio

import pytest
from datalic_db_core.read_only import ReadOnlyViolationError

from datalic_mongodb.access_control import (
    JS_EXECUTION_OPERATORS,
    READ_ONLY_DENIED_KEYS,
    enforce_mongo_read_query,
    find_read_only_violation,
)
from datalic_mongodb.connector import MongoDBConnector

NESTED_PIPELINE_BYPASSES = [
    [{"$lookup": {"from": "a", "as": "x", "pipeline": [{"$merge": {"into": "b"}}]}}],
    [{"$lookup": {"from": "a", "as": "x", "pipeline": [
        {"$lookup": {"from": "c", "as": "y", "pipeline": [{"$out": "evil"}]}}]}}],
    [{"$facet": {"ok": [{"$count": "n"}], "bad": [{"$out": "evil"}]}}],
    [{"$unionWith": {"coll": "a", "pipeline": [{"$merge": {"into": "b"}}]}}],
    [{"$match": {"$where": "sleep(10000) || true"}}],
    [{"$match": {"$and": [{"a": 1}, {"$where": "true"}]}}],
    [{"$match": {"$expr": {"$function": {"body": "function(){return 1}", "args": [], "lang": "js"}}}}],
    [{"$addFields": {"x": {"$function": {"body": "f", "args": [], "lang": "js"}}}}],
    [{"$group": {"_id": None, "v": {"$accumulator": {"init": "f", "accumulate": "g",
                                                     "accumulateArgs": [], "merge": "h", "lang": "js"}}}}],
]

FIND_BYPASSES = [
    {"collection": "orders", "$where": "this.a > 1"},
    {"collection": "orders", "filter": {"$or": [{"a": 1}, {"$where": "true"}]}},
    {"collection": "orders", "filter": {"$expr": {"$function": {"body": "f", "args": [], "lang": "js"}}}},
    {"collection": "orders", "projection": {"x": {"$function": {"body": "f", "args": [], "lang": "js"}}}},
]

LEGITIMATE_READS = [
    [{"$match": {"status": "done"}}, {"$group": {"_id": "$region", "n": {"$sum": 1}}}],
    [{"$lookup": {"from": "a", "as": "x", "pipeline": [{"$match": {"$expr": {"$eq": ["$k", 1]}}}]}}],
    [{"$facet": {"by_status": [{"$sortByCount": "$status"}], "n": [{"$count": "n"}]}}],
    [{"$unionWith": {"coll": "archive", "pipeline": [{"$project": {"a": 1}}]}}],
    # A field VALUE that merely spells an operator is data, not an operator.
    [{"$match": {"note": "$where"}}],
]


def test_denied_vocabulary_is_pinned():
    assert JS_EXECUTION_OPERATORS == frozenset({"$where", "$function", "$accumulator"})
    assert READ_ONLY_DENIED_KEYS == frozenset(
        {"$out", "$merge", "$where", "$function", "$accumulator"}
    )


@pytest.mark.parametrize("pipeline", NESTED_PIPELINE_BYPASSES)
def test_nested_bypass_is_refused_by_the_read_guard(pipeline):
    with pytest.raises(ValueError, match="Read-only mode"):
        enforce_mongo_read_query(pipeline)


@pytest.mark.parametrize("pipeline", NESTED_PIPELINE_BYPASSES)
def test_nested_bypass_is_refused_by_access_control(pipeline):
    """The access-control seam (``ConnectionManager.enforce_read_only``)
    raises the canonical non-retriable error."""
    c = MongoDBConnector.__new__(MongoDBConnector)
    with pytest.raises(ReadOnlyViolationError):
        c.enforce_read_only(pipeline)
    with pytest.raises(ReadOnlyViolationError):
        c.enforce_read_only({"collection": "orders", "pipeline": pipeline})


@pytest.mark.parametrize("pipeline", LEGITIMATE_READS)
def test_nested_reads_pass(pipeline):
    assert find_read_only_violation(pipeline) is None
    enforce_mongo_read_query(pipeline)
    MongoDBConnector.__new__(MongoDBConnector).enforce_read_only(pipeline)


def _capturing_connector(cap: dict) -> MongoDBConnector:
    c = MongoDBConnector.__new__(MongoDBConnector)

    async def _agg(pipeline, max_rows, collection, **kwargs):
        cap["pipeline"] = pipeline
        return []

    async def _find(query, max_rows, **kwargs):
        cap["find"] = query
        return []

    c._execute_aggregation = _agg
    c._execute_find = _find
    return c


@pytest.mark.parametrize("pipeline", NESTED_PIPELINE_BYPASSES)
def test_execute_refuses_nested_bypass_before_the_driver(pipeline):
    cap: dict = {}
    c = _capturing_connector(cap)
    with pytest.raises(ValueError, match="Read-only mode"):
        asyncio.run(c.execute({"collection": "orders", "pipeline": pipeline}))
    assert cap == {}


@pytest.mark.parametrize("query", FIND_BYPASSES)
def test_execute_find_path_refuses_nested_javascript(query):
    cap: dict = {}
    c = _capturing_connector(cap)
    with pytest.raises(ValueError, match=r"Read-only mode.*\$(where|function)"):
        asyncio.run(c.execute(dict(query)))
    assert cap == {}


def test_execute_find_path_still_runs_plain_filters():
    cap: dict = {}
    c = _capturing_connector(cap)
    asyncio.run(c.execute({"collection": "orders", "filter": {"status": "done"}}))
    assert cap["find"]["filter"] == {"status": "done"}
