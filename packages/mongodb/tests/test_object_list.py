"""Tests for MongoDBConnector's SupportsObjectList (object-browser catalog).

MongoDB is a document store: its object taxonomy is databases / collections /
views / indexes / schema-validators, NOT the relational set. These tests pin
the category contract and the per-category native listings.

Tests stub motor's client/db/collection handles since spinning up MongoDB in
CI is heavy — mirrors the stub pattern in test_analyze_column.py.
"""

from __future__ import annotations

import asyncio
from typing import Any

import pytest
from pymongo.errors import OperationFailure

from datalic_db_core import SupportsObjectList
from datalic_mongodb import MongoDBConnector
from datalic_mongodb.objects import _UNAUTHORIZED


def _run(coro):
    return asyncio.new_event_loop().run_until_complete(coro)


class _StubCursor:
    """Mimics motor's list_collections() async cursor."""

    def __init__(self, docs: list[dict[str, Any]]):
        self._docs = docs

    async def to_list(self, length=None):
        return list(self._docs)


class _StubCollection:
    """Mimics motor's AsyncIOMotorCollection — index_information only."""

    def __init__(self, indexes: dict[str, Any]):
        self._indexes = indexes

    async def index_information(self):
        return dict(self._indexes)


class _StubDB:
    """Mimics motor's AsyncIOMotorDatabase."""

    def __init__(self, name: str, collection_infos: list[dict], indexes_by_coll: dict[str, dict]):
        self.name = name
        self._collection_infos = collection_infos
        self._indexes_by_coll = indexes_by_coll

    async def list_collections(self):
        return _StubCursor(self._collection_infos)

    def __getitem__(self, name: str) -> _StubCollection:
        return _StubCollection(self._indexes_by_coll.get(name, {}))


class _StubClient:
    """Mimics motor's AsyncIOMotorClient — db lookup + list_database_names."""

    def __init__(self, dbs: dict[str, _StubDB], db_names: list[str]):
        self._dbs = dbs
        self._db_names = db_names

    async def list_database_names(self):
        return list(self._db_names)

    def __getitem__(self, name: str) -> _StubDB:
        return self._dbs[name]


# Canned collection-info dicts as Mongo's listCollections returns them.
_COLLECTION_INFOS = [
    {"name": "orders", "type": "collection", "options": {}},
    {"name": "customers", "type": "collection", "options": {
        "validator": {"$jsonSchema": {"bsonType": "object"}}
    }},
    {"name": "active_orders", "type": "view", "options": {
        "viewOn": "orders", "pipeline": [{"$match": {"status": "active"}}]
    }},
    {"name": "system.views", "type": "collection", "options": {}},  # filtered out
]

_INDEXES_BY_COLL = {
    "orders": {
        "_id_": {"key": [("_id", 1)]},
        "status_1": {"key": [("status", 1)], "unique": False},
    },
}


@pytest.fixture
def conn():
    """A connector wired to stub motor handles.

    Sibling test modules permanently overwrite the class-level ``_db``
    property and never restore it, so we pin a known-good ``_db`` here and
    restore the original descriptor on teardown — keeping this module
    order-independent and not leaking back into the others.
    """
    original_db = MongoDBConnector.__dict__["_db"]
    MongoDBConnector._db = property(lambda self: self._client[self._db_name])

    c = MongoDBConnector({"database": "shop"})
    stub_db = _StubDB("shop", _COLLECTION_INFOS, _INDEXES_BY_COLL)
    c._client = _StubClient(
        dbs={"shop": stub_db, "analytics": stub_db},
        db_names=["shop", "analytics", "admin", "local", "config"],
    )
    try:
        yield c
    finally:
        MongoDBConnector._db = original_db


def test_connector_implements_object_list_protocol(conn):
    c = conn
    assert isinstance(c, SupportsObjectList)


def test_category_keys_are_the_document_taxonomy(conn):
    c = conn
    cats = _run(c.list_object_categories())
    assert [cat.key for cat in cats] == [
        "databases", "collections", "views", "indexes", "validators",
    ]


def test_category_native_terms(conn):
    c = conn
    cats = {cat.key: cat for cat in _run(c.list_object_categories())}
    assert cats["databases"].native_term == "DATABASE"
    assert cats["collections"].native_term == "COLLECTION"
    assert cats["views"].native_term == "VIEW"
    assert cats["indexes"].native_term == "INDEX"
    assert cats["validators"].native_term == "VALIDATOR"
    # has_children: databases/collections/views are expandable.
    assert cats["databases"].has_children is True
    assert cats["collections"].has_children is True
    assert cats["views"].has_children is True
    assert cats["indexes"].has_children is False
    assert cats["validators"].has_children is False


def test_unknown_category_raises(conn):
    c = conn
    with pytest.raises(ValueError, match="unknown object category"):
        _run(c.list_objects("bogus"))


def test_databases_skips_system_dbs(conn):
    c = conn
    objs = _run(c.list_objects("databases"))
    names = [o.name for o in objs]
    assert names == ["analytics", "shop"]  # sorted, system DBs skipped
    assert all(o.native_type == "DATABASE" for o in objs)


def test_databases_unauthorized_falls_back_to_connected_db(conn):
    """A scoped least-privilege user can't run cluster-level listDatabases
    (OperationFailure code 13). Rather than 502, the catalog degrades to the
    one database the connection is bound to. Otherwise, listing databases fails
    with "Command listDatabases requires authentication" for a connection whose
    user only has access to its own database.
    """
    c = conn

    async def _raise_unauthorized():
        raise OperationFailure(
            "Command listDatabases requires authentication", code=_UNAUTHORIZED
        )

    c._client.list_database_names = _raise_unauthorized
    objs = _run(c.list_objects("databases"))
    assert [o.name for o in objs] == ["shop"]  # the connected db only
    assert objs[0].native_type == "DATABASE"


def test_databases_non_auth_operation_failure_propagates(conn):
    """A listDatabases failure that is NOT an authorization error is real and
    must propagate — we only degrade on Unauthorized (code 13)."""
    c = conn

    async def _raise_other():
        raise OperationFailure("network blip", code=89)  # NetworkTimeout

    c._client.list_database_names = _raise_other
    with pytest.raises(OperationFailure, match="network blip"):
        _run(c.list_objects("databases"))


def test_collections_only_returns_collection_type(conn):
    c = conn
    objs = _run(c.list_objects("collections"))
    names = [o.name for o in objs]
    # 'active_orders' (view) and 'system.views' excluded.
    assert names == ["customers", "orders"]
    assert all(o.native_type == "COLLECTION" for o in objs)
    assert all(o.namespace == "shop" for o in objs)


def test_views_only_returns_view_type_with_view_on_meta(conn):
    c = conn
    objs = _run(c.list_objects("views"))
    assert [o.name for o in objs] == ["active_orders"]
    view = objs[0]
    assert view.native_type == "VIEW"
    assert view.meta["viewOn"] == "orders"


def test_validators_only_returns_collections_with_a_validator(conn):
    c = conn
    objs = _run(c.list_objects("validators"))
    assert [o.name for o in objs] == ["customers"]
    assert objs[0].native_type == "VALIDATOR"
    assert objs[0].meta["has_validator"] is True


def test_indexes_for_a_collection_namespace(conn):
    c = conn
    objs = _run(c.list_objects("indexes", namespace="orders"))
    names = sorted(o.name for o in objs)
    assert names == ["_id_", "status_1"]
    assert all(o.native_type == "INDEX" for o in objs)
    assert all(o.namespace == "orders" for o in objs)


def test_indexes_without_collection_namespace_raises(conn):
    c = conn
    with pytest.raises(ValueError, match="indexes require a collection namespace"):
        _run(c.list_objects("indexes"))


def test_collections_scoped_to_explicit_database_namespace(conn):
    c = conn
    objs = _run(c.list_objects("collections", namespace="analytics"))
    # Same stub DB handle backs 'analytics' here; namespace stamps the db name.
    assert all(o.namespace == "shop" for o in objs)  # stub_db.name == "shop"
    assert [o.name for o in objs] == ["customers", "orders"]
