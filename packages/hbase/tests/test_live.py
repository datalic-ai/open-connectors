"""Live tests against the seeded HBase standalone (Thrift gateway) (DATALIC_INTEGRATION=1).

Start: docker compose -f tests/fixtures/docker-compose.yml up -d, then
python tests/fixtures/seed.py (HBASE_THRIFT_PORT defaults to 59090).
"""
from __future__ import annotations

import os

import pytest

from datalic_hbase import HBaseConnector, HBaseWriteRefused

pytestmark = pytest.mark.skipif(os.environ.get("DATALIC_INTEGRATION") != "1", reason="needs the seeded HBase Thrift gateway")


@pytest.fixture
async def conn():
    c = HBaseConnector({"host": os.environ.get("HBASE_HOST", "127.0.0.1"), "port": int(os.environ.get("HBASE_THRIFT_PORT", 59090))})
    yield c
    await c.disconnect()


async def test_live_catalog(conn) -> None:
    assert await conn.test_connection()
    assert [t["name"] for t in await conn.list_tables()] == ["carts", "inventory", "sessions"]
    cols = {c.name: c for c in (await conn.describe_table("carts")).columns}
    assert {"row_key", "cart:status", "cart:items", "cart:total", "meta:channel"} <= set(cols)
    assert cols["cart:items"].data_type == "integer"


async def test_live_reads(conn) -> None:
    one = await conn.execute({"table": "carts", "row_key": "store#boulder#cust#0001"})
    assert one.rows[0]["cart:status"] == "open" and one.rows[0]["cart:items"] == 2
    denver = await conn.execute({"table": "carts", "prefix": "store#denver#"})
    assert denver.row_count == 10 and all(r["row_key"].startswith("store#denver#") for r in denver.rows)
    rng = await conn.execute({"table": "inventory", "start": "sku#TENT", "end": "sku#TENU", "columns": ["stock:qty"]})
    assert [r["row_key"] for r in rng.rows] == ["sku#TENT-2P#wh#wh-east", "sku#TENT-2P#wh#wh-west",
                                               "sku#TENT-4P#wh#wh-east", "sku#TENT-4P#wh#wh-west"]
    assert set(rng.rows[0]) == {"row_key", "stock:qty"}
    multi = await conn.execute({"table": "sessions", "row_keys": ["sess#20261102#0001", "sess#20261103#0002"]})
    assert multi.row_count == 2
    page = await conn.read_rows("carts", limit=5, offset=5)
    assert page.row_count == 5


async def test_live_analyze_and_refusal(conn) -> None:
    env = await conn.analyze_column("carts", "cart:status", top_n=3)
    assert env["row_count"] == 30 and env["top_values"][0] == {"value": "open", "count": 15}
    qty = await conn.analyze_column("inventory", "stock:qty", where_clause="sku#TENT")
    assert qty["inferred_type"] == "numeric" and qty["min"] == 5 and qty["max"] == 18
    with pytest.raises(HBaseWriteRefused):
        await conn.execute({"table": "carts", "row_key": "store#denver#cust#0003", "delete_from_row": True})
    still = await conn.execute({"table": "carts", "row_key": "store#denver#cust#0003"})
    assert still.row_count == 1


async def test_live_scan_filter(conn) -> None:
    r = await conn.execute({"table": "carts", "prefix": "store#seattle#",
                            "filter": "SingleColumnValueFilter('cart', 'status', =, 'binary:abandoned', true, true)"})
    assert r.row_count > 0 and all(x["cart:status"] == "abandoned" for x in r.rows)
    assert all(x["row_key"].startswith("store#seattle#") for x in r.rows)
