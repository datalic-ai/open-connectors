"""read_rows is a faithful read (no TABLESAMPLE) — SupportsRowRead for diffs."""
from __future__ import annotations
import asyncio
from datalic_trino.connector import TrinoConnector
from datalic_db_core import QueryResponse


def test_read_rows_uses_offset_limit_not_tablesample():
    c = TrinoConnector.__new__(TrinoConnector)
    c._catalog = "cat"
    c._schema = "sch"
    captured = {}
    async def fake_execute(query, max_rows=1000):
        captured["q"] = query
        return QueryResponse(columns=[], rows=[], row_count=0, database_type="trino")
    c.execute = fake_execute
    asyncio.run(c.read_rows("orders", limit=10, offset=5))
    assert "TABLESAMPLE" not in captured["q"]
    assert "OFFSET 5" in captured["q"]
    assert "LIMIT 10" in captured["q"]
    assert "cat.sch.orders" in captured["q"]
