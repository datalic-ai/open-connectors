"""Tests for MongoDBConnector's SupportsObjectSearch (name search).

MongoDB has no catalog SQL, so search scans collection / view / index NAMES
from the native client for a case-insensitive substring match, then defers to
the shared dialect-agnostic rank_object_matches. These tests pin the name→
DbObject mapping per source, ranking, and the final limit cap.

Stub motor handles since spinning up MongoDB in CI is heavy — mirrors the stub
pattern in test_object_list.py.
"""

from __future__ import annotations

import asyncio
from typing import Any


from datalic_db_core import MATCH_EXACT, SupportsObjectSearch
from datalic_mongodb import MongoDBConnector


def _run(coro):
    return asyncio.new_event_loop().run_until_complete(coro)


class _StubCursor:
    def __init__(self, docs: list[dict[str, Any]]):
        self._docs = docs

    async def to_list(self, length=None):
        return list(self._docs)


class _StubCollection:
    def __init__(self, indexes: dict[str, Any]):
        self._indexes = indexes

    async def index_information(self):
        return dict(self._indexes)


class _StubDB:
    def __init__(self, name: str, collection_infos: list[dict], indexes_by_coll: dict[str, dict]):
        self.name = name
        self._collection_infos = collection_infos
        self._indexes_by_coll = indexes_by_coll

    async def list_collections(self, filter=None):
        return _StubCursor(self._collection_infos)

    def __getitem__(self, name: str) -> _StubCollection:
        return _StubCollection(self._indexes_by_coll.get(name, {}))


def _connector(collection_infos, indexes_by_coll=None):
    original_db = MongoDBConnector.__dict__["_db"]
    MongoDBConnector._db = property(lambda self: self._client[self._db_name])
    c = MongoDBConnector({"database": "shop"})
    stub_db = _StubDB("shop", collection_infos, indexes_by_coll or {})
    # _client is indexed by db name inside the _db property.
    c._client = {"shop": stub_db}
    c._restore_db = lambda: setattr(MongoDBConnector, "_db", original_db)
    return c


def test_connector_satisfies_protocol():
    c = _connector([])
    try:
        assert isinstance(c, SupportsObjectSearch)
    finally:
        c._restore_db()


def test_collection_and_view_names_mapped_to_categories():
    c = _connector([
        {"name": "orders", "type": "collection", "options": {}},
        {"name": "order_archive", "type": "collection", "options": {}},
        {"name": "active_orders", "type": "view", "options": {}},
        {"name": "customers", "type": "collection", "options": {}},
        {"name": "system.views", "type": "collection", "options": {}},
    ])
    try:
        hits = _run(c.search_objects("order"))
        by_name = {h.name: h.category for h in hits}
        assert by_name == {
            "orders": "collections",
            "order_archive": "collections",
            "active_orders": "views",
        }
        assert all(h.namespace == "shop" for h in hits)
    finally:
        c._restore_db()


def test_case_insensitive_substring_match():
    c = _connector([
        {"name": "OrderItems", "type": "collection", "options": {}},
        {"name": "customers", "type": "collection", "options": {}},
    ])
    try:
        hits = _run(c.search_objects("order"))
        assert [h.name for h in hits] == ["OrderItems"]
    finally:
        c._restore_db()


def test_index_hits_carry_collection_in_meta():
    c = _connector(
        [{"name": "orders", "type": "collection", "options": {}}],
        indexes_by_coll={"orders": {"_id_": {}, "status_orders_1": {}}},
    )
    try:
        hits = _run(c.search_objects("orders"))
        index_hits = [h for h in hits if h.category == "indexes"]
        assert [h.name for h in index_hits] == ["status_orders_1"]
        assert index_hits[0].meta["table"] == "orders"
        assert index_hits[0].native_type == "INDEX"
    finally:
        c._restore_db()


def test_results_are_ranked_exact_first():
    c = _connector([
        {"name": "order_status", "type": "collection", "options": {}},
        {"name": "status", "type": "collection", "options": {}},
    ])
    try:
        hits = _run(c.search_objects("status"))
        assert hits[0].name == "status"
        assert hits[0].meta["match"] == MATCH_EXACT
    finally:
        c._restore_db()


def test_limit_caps_final_result():
    c = _connector([
        {"name": f"orders_{i}", "type": "collection", "options": {}}
        for i in range(20)
    ])
    try:
        hits = _run(c.search_objects("orders", limit=5))
        assert len(hits) == 5
    finally:
        c._restore_db()
