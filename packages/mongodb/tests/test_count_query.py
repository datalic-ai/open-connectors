"""count_query() counts a query result (SupportsQueryCount) for MongoDB.

Pins the native count dispatch: an appended ``$count`` stage for an aggregation
pipeline (honoring an inline ``$limit``), ``count_documents(filter)`` for a
find, and the collection-required rejection — mirroring execute()'s dispatch.
"""

from __future__ import annotations

import asyncio

import pytest

from datalic_mongodb.connector import MongoDBConnector


class _AggCursor:
    def __init__(self, cap):
        self.cap = cap

    async def to_list(self, n):
        return [{"_n": 12480}]


class _Coll:
    def __init__(self, cap):
        self.cap = cap

    def aggregate(self, pipeline):
        self.cap["pipeline"] = pipeline
        return _AggCursor(self.cap)

    async def count_documents(self, filt):
        self.cap["count_filter"] = filt
        return 99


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


def test_find_shape_counts_documents():
    cap: dict = {}
    n = asyncio.run(_conn(cap).count_query({"collection": "orders", "filter": {"x": 1}}))
    assert n == 99
    assert cap["collection"] == "orders"
    assert cap["count_filter"] == {"x": 1}


def test_find_without_filter_counts_all():
    cap: dict = {}
    n = asyncio.run(_conn(cap).count_query({"collection": "orders", "filter": {}}))
    assert n == 99
    assert cap["count_filter"] == {}


def test_pipeline_shape_appends_count_stage():
    cap: dict = {}
    n = asyncio.run(_conn(cap).count_query(
        {"collection": "orders", "pipeline": [{"$match": {"x": 1}}, {"$limit": 10}]}
    ))
    assert n == 12480
    # The user's stages are preserved and a $count is appended last, so an
    # inline $limit is counted (the count reflects what the query returns).
    assert cap["pipeline"] == [{"$match": {"x": 1}}, {"$limit": 10}, {"$count": "_n"}]


def test_json_string_query_is_parsed():
    cap: dict = {}
    n = asyncio.run(_conn(cap).count_query('{"collection": "orders", "filter": {}}'))
    assert n == 99
    assert cap["collection"] == "orders"


def test_missing_collection_raises():
    with pytest.raises(ValueError, match="collection"):
        asyncio.run(_conn({}).count_query({"filter": {}}))
