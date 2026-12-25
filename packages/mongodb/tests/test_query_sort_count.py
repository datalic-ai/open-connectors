"""execute/read_rows sort+paging and count_rows for MongoDB.

The cross-dialect router can't compose Mongo's sort/skip — those are native
($sort/$skip stages, cursor .sort()/.skip()), so they're pinned here. Covers:
the find shape, the aggregation-pipeline shape, read_rows sorting, an exact
count, and a rejected sort direction.
"""

from __future__ import annotations

import asyncio

import pytest

from datalic_mongodb.connector import MongoDBConnector


class _Cursor:
    def __init__(self, cap):
        self.cap = cap

    def sort(self, *args):
        self.cap.setdefault("sort", []).append(args)
        return self

    def skip(self, n):
        self.cap["skip"] = n
        return self

    def limit(self, n):
        self.cap["limit"] = n
        return self

    async def to_list(self, n):
        return []


class _AggCursor:
    def __init__(self, cap):
        self.cap = cap

    async def to_list(self, n):
        return []


class _Coll:
    def __init__(self, cap):
        self.cap = cap

    def find(self, filt, projection=None):
        self.cap["find_filter"] = filt
        return _Cursor(self.cap)

    def aggregate(self, pipeline):
        self.cap["pipeline"] = pipeline
        return _AggCursor(self.cap)

    async def count_documents(self, filt):
        self.cap["count_filter"] = filt
        return 7


class _DB:
    def __init__(self, cap):
        self.cap = cap

    def __getitem__(self, name):
        self.cap["collection"] = name
        return _Coll(self.cap)


class _Client:
    def __init__(self, cap):
        self.cap = cap

    def __getitem__(self, name):
        return _DB(self.cap)


def _conn(cap):
    c = MongoDBConnector.__new__(MongoDBConnector)
    c._db_name = "testdb"
    c._client = _Client(cap)
    return c


def test_pipeline_gets_sort_skip_limit_stages():
    cap: dict = {}
    asyncio.run(_conn(cap).execute(
        {"collection": "orders", "pipeline": [{"$match": {"x": 1}}]},
        max_rows=50, order_by="amount", order_dir="desc", offset=5,
    ))
    pipeline = cap["pipeline"]
    assert {"$sort": {"amount": -1}} in pipeline
    assert {"$skip": 5} in pipeline
    assert {"$limit": 50} in pipeline
    # sort before skip before limit
    assert pipeline.index({"$sort": {"amount": -1}}) < pipeline.index({"$skip": 5})


def test_find_gets_sort_and_skip():
    cap: dict = {}
    asyncio.run(_conn(cap).execute(
        {"collection": "orders", "filter": {"x": 1}},
        max_rows=50, order_by="amount", order_dir="asc", offset=3,
    ))
    assert cap["sort"] == [("amount", 1)]
    assert cap["skip"] == 3


def test_read_rows_sorts_by_field():
    cap: dict = {}
    asyncio.run(_conn(cap).read_rows("orders", limit=10, offset=2,
                                     order_by="amount", order_dir="desc"))
    assert cap["sort"] == [("amount", -1)]
    assert cap["skip"] == 2
    assert cap["limit"] == 10


def test_read_rows_defaults_to_stable_id_sort():
    cap: dict = {}
    asyncio.run(_conn(cap).read_rows("orders", limit=10, offset=0))
    assert cap["sort"] == [("_id", 1)]


def test_count_rows_uses_count_documents():
    cap: dict = {}
    total = asyncio.run(_conn(cap).count_rows("orders"))
    assert total == 7
    assert cap["count_filter"] == {}


def test_unknown_direction_raises():
    with pytest.raises(ValueError, match="unknown sort direction"):
        asyncio.run(_conn({}).read_rows("orders", limit=10, order_by="amount", order_dir="up"))
