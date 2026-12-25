"""read_rows scrolls the whole index (SupportsRowRead contract for diffs)."""
from __future__ import annotations
import asyncio
from datalic_elasticsearch.connector import ElasticsearchConnector


class _FakeES:
    def __init__(self, pages):
        self._pages = list(pages); self._i = 0; self.cleared = False
    async def search(self, index, body, scroll):
        return self._next()
    async def scroll(self, scroll_id, scroll):
        return self._next()
    async def clear_scroll(self, scroll_id):
        self.cleared = True
    def _next(self):
        hits = self._pages[self._i] if self._i < len(self._pages) else []
        self._i += 1
        return {"_scroll_id": "s", "hits": {"hits": hits}}


def _conn(pages):
    c = ElasticsearchConnector.__new__(ElasticsearchConnector)
    c._client = _FakeES(pages)
    return c


def test_read_rows_scrolls_all_pages_and_clears():
    pages = [
        [{"_id": "1", "_source": {"a": 1}}, {"_id": "2", "_source": {"a": 2}}],
        [{"_id": "3", "_source": {"a": 3}}],
        [],
    ]
    c = _conn(pages)
    out = asyncio.run(c.read_rows("orders", limit=10))
    assert [r["a"] for r in out.rows] == [1, 2, 3]
    assert out.row_count == 3
    assert c._client.cleared


def test_read_rows_offset_and_limit_slice():
    pages = [[{"_id": str(i), "_source": {"a": i}} for i in range(5)], []]
    out = asyncio.run(_conn(pages).read_rows("orders", limit=2, offset=1))
    assert [r["a"] for r in out.rows] == [1, 2]
