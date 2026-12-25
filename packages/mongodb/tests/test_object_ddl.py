"""Tests for MongoDBConnector's SupportsObjectDDL (object definition text).

MongoDB has no CREATE statements, so "DDL" is the object's definition document
rendered as readable text: a view's source collection + aggregation pipeline,
and a collection's JSON-schema validator. These tests pin which categories
have DDL, that unknown/non-DDL categories raise before touching the client,
and the rendered shape.

Stub motor handles since spinning up MongoDB in CI is heavy — mirrors the stub
pattern in test_object_list.py.
"""

from __future__ import annotations

import asyncio
import json
from typing import Any

import pytest

from datalic_db_core import SupportsObjectDDL
from datalic_mongodb import MongoDBConnector


def _run(coro):
    return asyncio.new_event_loop().run_until_complete(coro)


class _StubCursor:
    def __init__(self, docs: list[dict[str, Any]]):
        self._docs = docs

    async def to_list(self, length=None):
        return list(self._docs)


class _StubDB:
    """Mimics motor's AsyncIOMotorDatabase — list_collections honors filter."""

    def __init__(self, name: str, collection_infos: list[dict]):
        self.name = name
        self._collection_infos = collection_infos
        self.calls: list[Any] = []

    async def list_collections(self, filter=None):
        self.calls.append(filter)
        if filter and "name" in filter:
            wanted = filter["name"]
            docs = [c for c in self._collection_infos if c.get("name") == wanted]
        else:
            docs = list(self._collection_infos)
        return _StubCursor(docs)


class _StubClient:
    def __init__(self, dbs: dict[str, _StubDB]):
        self._dbs = dbs

    def __getitem__(self, name: str) -> _StubDB:
        return self._dbs[name]


_COLLECTION_INFOS = [
    {"name": "orders", "type": "collection", "options": {}},
    {"name": "customers", "type": "collection", "options": {
        "validator": {"$jsonSchema": {"bsonType": "object", "required": ["email"]}}
    }},
    {"name": "active_orders", "type": "view", "options": {
        "viewOn": "orders", "pipeline": [{"$match": {"status": "active"}}]
    }},
]


@pytest.fixture
def conn():
    original_db = MongoDBConnector.__dict__["_db"]
    MongoDBConnector._db = property(lambda self: self._client[self._db_name])

    c = MongoDBConnector({"database": "shop"})
    stub_db = _StubDB("shop", _COLLECTION_INFOS)
    c._client = _StubClient(dbs={"shop": stub_db})
    c._stub_db = stub_db  # for call inspection
    try:
        yield c
    finally:
        MongoDBConnector._db = original_db


def test_connector_satisfies_protocol(conn):
    assert isinstance(conn, SupportsObjectDDL)


def test_non_ddl_category_raises_without_touching_client(conn):
    with pytest.raises(ValueError, match="no DDL for object category: collections"):
        _run(conn.get_object_ddl("orders", "collections"))
    assert conn._stub_db.calls == []  # rejected before any client call


def test_unknown_category_raises_without_touching_client(conn):
    with pytest.raises(ValueError, match="no DDL for object category: bogus"):
        _run(conn.get_object_ddl("orders", "bogus"))
    assert conn._stub_db.calls == []


def test_view_ddl_renders_view_on_and_pipeline(conn):
    ddl = _run(conn.get_object_ddl("active_orders", "views"))
    assert conn._stub_db.calls == [{"name": "active_orders"}]
    assert "active_orders" in ddl
    # The JSON body carries the source collection + aggregation pipeline.
    body = ddl.split("\n", 1)[1]
    parsed = json.loads(body)
    assert parsed["viewOn"] == "orders"
    assert parsed["pipeline"] == [{"$match": {"status": "active"}}]


def test_validator_ddl_renders_json_schema(conn):
    ddl = _run(conn.get_object_ddl("customers", "validators"))
    body = ddl.split("\n", 1)[1]
    parsed = json.loads(body)
    assert parsed == {"$jsonSchema": {"bsonType": "object", "required": ["email"]}}


def test_missing_object_raises(conn):
    with pytest.raises(ValueError, match="object not found: shop.gone"):
        _run(conn.get_object_ddl("gone", "views"))


def test_validator_on_collection_without_validator_raises(conn):
    with pytest.raises(ValueError, match="collection has no validator: shop.orders"):
        _run(conn.get_object_ddl("orders", "validators"))


def test_explicit_namespace_selects_database(conn):
    other = _StubDB("analytics", _COLLECTION_INFOS)
    conn._client._dbs["analytics"] = other
    ddl = _run(conn.get_object_ddl("active_orders", "views", namespace="analytics"))
    assert "analytics.active_orders" in ddl
    assert other.calls == [{"name": "active_orders"}]
