"""read_rows pages a Scan to read every item (SupportsRowRead, for diffs)."""
from __future__ import annotations
import asyncio
from datalic_dynamodb.connector import DynamoDBConnector


class _FakeDynamo:
    def __init__(self, pages):
        self._pages = list(pages); self._i = 0
    async def scan(self, **kw):
        items = self._pages[self._i] if self._i < len(self._pages) else []
        last = self._i >= len(self._pages) - 1
        self._i += 1
        out = {"Items": items}
        if not last:
            out["LastEvaluatedKey"] = {"k": {"S": "x"}}
        return out


def _conn(pages):
    c = DynamoDBConnector.__new__(DynamoDBConnector)
    c._client = _FakeDynamo(pages)
    async def _noop():
        return None
    c.connect = _noop
    return c


def test_read_rows_paginates_scan():
    pages = [
        [{"id": {"S": "1"}}, {"id": {"S": "2"}}],
        [{"id": {"S": "3"}}],
    ]
    out = asyncio.run(_conn(pages).read_rows("orders", limit=10))
    assert out.row_count == 3
    assert [r["id"] for r in out.rows] == ["1", "2", "3"]


def test_read_rows_offset_and_limit():
    pages = [[{"id": {"S": str(i)}} for i in range(5)]]
    out = asyncio.run(_conn(pages).read_rows("orders", limit=2, offset=1))
    assert [r["id"] for r in out.rows] == ["1", "2"]


def test_read_rows_accepts_the_grid_sort():
    """The Data grid calls read_rows(table, limit=, offset=, order_by=, order_dir=) for every engine.

    Symptom: DynamoDB tables showed no rows in the Data grid, only
    "read_rows() got an unexpected keyword argument 'order_by'". The fixing
    commit gave read_rows the grid's sort arguments; a sort scans and sorts here.
    """
    pages = [[{"id": {"S": "b"}, "n": {"N": "2"}}, {"id": {"S": "a"}, "n": {"N": "10"}}],
             [{"id": {"S": "c"}}]]
    out = asyncio.run(_conn(pages).read_rows("orders", limit=50, offset=0, order_by=None, order_dir="asc"))
    assert [r["id"] for r in out.rows] == ["b", "a", "c"]
    out = asyncio.run(_conn(pages).read_rows("orders", limit=50, offset=0, order_by="n", order_dir="desc"))
    assert [r["id"] for r in out.rows] == ["a", "b", "c"]  # 10 > 2; the item without n goes last


def test_read_rows_refuses_to_sort_a_table_larger_than_the_cap(monkeypatch):
    import datalic_dynamodb.connector as mod
    import pytest

    monkeypatch.setattr(mod, "SORT_SCAN_MAX", 2)
    pages = [[{"id": {"S": "1"}}, {"id": {"S": "2"}}], [{"id": {"S": "3"}}]]
    with pytest.raises(ValueError, match="cannot sort"):
        asyncio.run(_conn(pages).read_rows("orders", limit=1, order_by="id"))
