"""Grid contract: execute() sort/page, read_rows() sort, count_rows().

Trino spells the clause tail ``ORDER BY ... OFFSET m LIMIT n`` — OFFSET
precedes LIMIT, unlike Postgres. ANSI double-quote column quoting. These
tests pin the exact composed SQL via a fake _run / _run_with_description
harness (no live Trino needed).
"""
from __future__ import annotations

import asyncio

import pytest

from datalic_db_core import (
    QueryResponse,
    SupportsRowCount,
    SupportsRowRead,
)
from datalic_trino import CAPABILITIES, TrinoConnector


def _make_conn():
    c = TrinoConnector.__new__(TrinoConnector)
    c._catalog = "cat"
    c._schema = "sch"
    return c


def _capture_execute(c):
    captured = {}

    async def fake_run_with_description(sql):
        captured["sql"] = sql
        return [], []

    c._run_with_description = fake_run_with_description
    return captured


def test_execute_sort_page_orders_offset_before_limit():
    c = _make_conn()
    captured = _capture_execute(c)
    asyncio.run(
        c.execute(
            "SELECT * FROM t",
            max_rows=50,
            order_by="created_at",
            order_dir="desc",
            offset=100,
        )
    )
    assert (
        captured["sql"]
        == 'SELECT * FROM (SELECT * FROM t) ORDER BY "created_at" DESC OFFSET 100 LIMIT 51'
    )


def test_execute_default_path_unchanged_no_order_by():
    c = _make_conn()
    captured = _capture_execute(c)
    asyncio.run(c.execute("SELECT * FROM t", max_rows=50))
    assert captured["sql"] == "SELECT * FROM t"
    assert "ORDER BY" not in captured["sql"]


def test_execute_unknown_direction_raises():
    c = _make_conn()
    _capture_execute(c)
    with pytest.raises(ValueError, match="unknown sort direction"):
        asyncio.run(
            c.execute("SELECT * FROM t", order_by="x", order_dir="sideways")
        )


def test_read_rows_sort_then_offset_limit():
    c = _make_conn()
    captured = {}

    async def fake_execute(query, max_rows=1000):
        captured["q"] = query
        return QueryResponse(columns=[], rows=[], row_count=0, database_type="trino")

    c.execute = fake_execute
    asyncio.run(c.read_rows("orders", limit=20, offset=40, order_by="total"))
    q = captured["q"]
    assert 'ORDER BY "total" ASC' in q
    assert "OFFSET 40 LIMIT 20" in q
    assert q.index('ORDER BY "total" ASC') < q.index("OFFSET 40 LIMIT 20")


def test_count_rows_sql():
    c = _make_conn()
    captured = {}

    async def fake_run(sql):
        captured["sql"] = sql
        return [(0,)]

    c._run = fake_run
    total = asyncio.run(c.count_rows("orders"))
    assert captured["sql"] == "SELECT COUNT(*) FROM cat.sch.orders"
    assert total == 0


def test_isinstance_row_count_and_row_read():
    c = _make_conn()
    assert isinstance(c, SupportsRowCount)
    assert isinstance(c, SupportsRowRead)


def test_capabilities_importable():
    assert CAPABILITIES is not None
