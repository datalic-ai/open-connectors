"""DuckDB grid contract: execute sort/page, read_rows sort, count_rows.

DuckDB is embedded, so this is a real in-memory integration test (no server).
"""

import asyncio

import pytest

from datalic_db_core import SupportsRowCount, SupportsRowRead
from datalic_duckdb import CAPABILITIES
from datalic_duckdb.connector import DuckDBConnector


def _run(coro):
    return asyncio.new_event_loop().run_until_complete(coro)


async def _seed():
    c = DuckDBConnector({"path": ":memory:", "schema": "main"})
    await c.connect()
    c._conn.execute("CREATE TABLE t (id INTEGER, name VARCHAR)")
    c._conn.execute("INSERT INTO t VALUES (3,'c'),(1,'a'),(2,'b')")
    return c


def test_capabilities_exported():
    assert CAPABILITIES.sample is True and CAPABILITIES.ddl is True


def test_protocols():
    c = DuckDBConnector({"path": ":memory:"})
    assert isinstance(c, SupportsRowRead)
    assert isinstance(c, SupportsRowCount)


def test_execute_sorts_and_pages():
    async def go():
        c = await _seed()
        res = await c.execute("SELECT * FROM t", max_rows=10, order_by="id", order_dir="desc")
        return [r["id"] for r in res.rows]
    assert _run(go()) == [3, 2, 1]


def test_execute_offset_pages():
    async def go():
        c = await _seed()
        res = await c.execute("SELECT * FROM t", max_rows=1, order_by="id", order_dir="asc", offset=1)
        return [r["id"] for r in res.rows]
    assert _run(go()) == [2]


def test_execute_rejects_unknown_direction():
    async def go():
        c = await _seed()
        await c.execute("SELECT * FROM t", order_by="id", order_dir="sideways")
    with pytest.raises(ValueError, match="unknown sort direction"):
        _run(go())


def test_read_rows_sorts():
    async def go():
        c = await _seed()
        res = await c.read_rows("t", limit=2, offset=0, order_by="name", order_dir="asc")
        return [r["name"] for r in res.rows]
    assert _run(go()) == ["a", "b"]


def test_count_rows_exact():
    async def go():
        c = await _seed()
        return await c.count_rows("t")
    assert _run(go()) == 3
