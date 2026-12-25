"""Grid-browse contract: execute sort/page, read_rows sort, count_rows.

Mirrors the MongoDB reference connector's grid contract. The native sort
clause + paging are composed in this driver, and an
unknown sort direction raises before any client call.
"""

from __future__ import annotations

import asyncio

import pytest

from datalic_db_core import FeatureCapability
from datalic_db_core.interfaces import SupportsRowCount, SupportsRowRead
from datalic_opensearch.capabilities import CAPABILITIES
from datalic_opensearch.connector import OpenSearchConnector


def _run(coro):
    return asyncio.new_event_loop().run_until_complete(coro)


class _SearchClient:
    """Captures the search body for execute()."""

    def __init__(self):
        self.body = None
        self.index = None

    async def search(self, index, body):
        self.index = index
        self.body = body
        return {"hits": {"hits": [], "total": {"value": 0}}}


class _ScrollClient:
    """One page of scroll hits for read_rows()."""

    def __init__(self, hits):
        self._hits = hits
        self.body = None

    async def search(self, index, body, scroll):
        self.body = body
        return {"_scroll_id": "s", "hits": {"hits": self._hits}}

    async def scroll(self, scroll_id, scroll):
        return {"_scroll_id": "s", "hits": {"hits": []}}

    async def clear_scroll(self, scroll_id):
        pass


class _CountClient:
    def __init__(self, count):
        self._count = count
        self.index = None

    async def count(self, index):
        self.index = index
        return {"count": self._count}


def _conn(client):
    c = OpenSearchConnector.__new__(OpenSearchConnector)
    c._client = client
    return c


# --- execute: sort + page applied to the search body ---


def test_execute_applies_sort_and_offset_to_body():
    c = _conn(_SearchClient())
    _run(c.execute(
        {"index": "orders", "query": {"match_all": {}}},
        max_rows=50, order_by="created_at", order_dir="desc", offset=100,
    ))
    assert c._client.body["sort"] == [{"created_at": {"order": "desc"}}]
    assert c._client.body["from"] == 100


def test_execute_default_body_has_no_sort_or_from():
    c = _conn(_SearchClient())
    _run(c.execute({"index": "orders", "query": {"match_all": {}}}, max_rows=50))
    assert "sort" not in c._client.body
    assert "from" not in c._client.body


def test_execute_unknown_sort_direction_raises():
    c = _conn(_SearchClient())
    with pytest.raises(ValueError, match="unknown sort direction"):
        _run(c.execute(
            {"index": "orders", "query": {"match_all": {}}},
            order_by="created_at", order_dir="sideways",
        ))


# --- read_rows: sort with _doc tiebreak, default unchanged ---


def test_read_rows_with_order_by_sorts_with_doc_tiebreak():
    c = _conn(_ScrollClient([]))
    _run(c.read_rows("orders", limit=20, offset=0, order_by="total", order_dir="asc"))
    assert c._client.body["sort"] == [{"total": {"order": "asc"}}, "_doc"]


def test_read_rows_default_sort_is_doc_only():
    c = _conn(_ScrollClient([]))
    _run(c.read_rows("orders", limit=20))
    assert c._client.body["sort"] == ["_doc"]


def test_read_rows_unknown_sort_direction_raises():
    c = _conn(_ScrollClient([]))
    with pytest.raises(ValueError, match="unknown sort direction"):
        _run(c.read_rows("orders", limit=20, order_by="total", order_dir="sideways"))


# --- count_rows ---


def test_count_rows_uses_count_api():
    c = _conn(_CountClient(4242))
    out = _run(c.count_rows("orders"))
    assert out == 4242
    assert c._client.index == "orders"


# --- protocol + capability surface ---


def test_connector_satisfies_grid_protocols():
    c = _conn(_SearchClient())
    assert isinstance(c, SupportsRowCount)
    assert isinstance(c, SupportsRowRead)


def test_capabilities_importable():
    assert isinstance(CAPABILITIES, FeatureCapability)
