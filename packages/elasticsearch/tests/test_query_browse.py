"""Grid contract: execute sort/page, read_rows sort, count_rows.

Pins the browse-grid behavior — a grid sort
applies natively to the Query DSL body, paging uses ``from``, read_rows keeps
``_doc`` as a stable tiebreak, and count_rows uses the ES count API. The
default (no sort / offset=0) path stays byte-for-byte unchanged.
"""
from __future__ import annotations

import asyncio

import pytest

from datalic_db_core import SupportsRowCount, SupportsRowRead
from datalic_elasticsearch.capabilities import CAPABILITIES  # noqa: F401
from datalic_elasticsearch.connector import ElasticsearchConnector


class _FakeES:
    """Captures the body handed to search; serves canned pages for scroll."""

    def __init__(self, pages=None, count=0):
        self._pages = list(pages or [])
        self._i = 0
        self._count = count
        self.cleared = False
        self.last_search_body = None
        self.count_calls = []

    async def search(self, index, body, scroll=None):
        self.last_search_body = body
        return self._next()

    async def scroll(self, scroll_id, scroll):
        return self._next()

    async def clear_scroll(self, scroll_id):
        self.cleared = True

    async def count(self, index):
        self.count_calls.append(index)
        return {"count": self._count}

    def _next(self):
        hits = self._pages[self._i] if self._i < len(self._pages) else []
        self._i += 1
        return {"_scroll_id": "s", "hits": {"hits": hits}}


def _conn(pages=None, count=0):
    c = ElasticsearchConnector.__new__(ElasticsearchConnector)
    c._client = _FakeES(pages=pages, count=count)
    return c


def test_execute_applies_grid_sort_and_offset_natively():
    c = _conn()
    asyncio.run(
        c.execute(
            {"index": "orders", "query": {"match_all": {}}},
            max_rows=50,
            order_by="created_at",
            order_dir="desc",
            offset=100,
        )
    )
    body = c._client.last_search_body
    assert body["sort"] == [{"created_at": {"order": "desc"}}]
    assert body["from"] == 100


def test_execute_default_has_no_sort_or_from():
    c = _conn()
    asyncio.run(c.execute({"index": "orders", "query": {"match_all": {}}}, max_rows=50))
    body = c._client.last_search_body
    assert "sort" not in body
    assert "from" not in body


def test_execute_rejects_unknown_sort_direction():
    c = _conn()
    with pytest.raises(ValueError, match="unknown sort direction"):
        asyncio.run(
            c.execute(
                {"index": "orders", "query": {"match_all": {}}},
                order_dir="sideways",
                order_by="x",
            )
        )


def test_read_rows_applies_grid_sort_with_doc_tiebreak():
    c = _conn(pages=[[{"_id": "1", "_source": {"total": 1}}], []])
    asyncio.run(c.read_rows("orders", limit=20, offset=0, order_by="total", order_dir="asc"))
    body = c._client.last_search_body
    assert body["sort"] == [{"total": {"order": "asc"}}, "_doc"]


def test_read_rows_default_sort_is_doc_only():
    c = _conn(pages=[[{"_id": "1", "_source": {"a": 1}}], []])
    asyncio.run(c.read_rows("orders", limit=20))
    body = c._client.last_search_body
    assert body["sort"] == ["_doc"]


def test_read_rows_rejects_unknown_sort_direction():
    c = _conn()
    with pytest.raises(ValueError, match="unknown sort direction"):
        asyncio.run(c.read_rows("orders", limit=20, order_by="total", order_dir="sideways"))


def test_count_rows_uses_count_api():
    c = _conn(count=4242)
    out = asyncio.run(c.count_rows("orders"))
    assert out == 4242
    assert c._client.count_calls == ["orders"]


def test_connector_satisfies_row_count_and_row_read_protocols():
    c = _conn()
    assert isinstance(c, SupportsRowCount)
    assert isinstance(c, SupportsRowRead)
