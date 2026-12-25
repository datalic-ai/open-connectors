"""Live tests against seeded Aerospike CE (DATALIC_INTEGRATION=1).

Start: docker compose -f tests/fixtures/docker-compose.yml up -d, then
python tests/fixtures/seed.py (AEROSPIKE_PORT defaults to 53000).
"""
from __future__ import annotations

import os

import pytest

from datalic_aerospike import AerospikeConnector, AerospikeWriteRefused

pytestmark = pytest.mark.skipif(os.environ.get("DATALIC_INTEGRATION") != "1", reason="needs the seeded Aerospike fixture")


@pytest.fixture
async def conn():
    c = AerospikeConnector({"host": os.environ.get("AEROSPIKE_HOST", "127.0.0.1"), "port": int(os.environ.get("AEROSPIKE_PORT", 53000)),
                            "namespace": "test"})
    yield c
    await c.disconnect()


async def test_live_catalog(conn) -> None:
    assert (await conn.get_version()).startswith("Aerospike 7.")
    tables = {t["name"]: t for t in await conn.list_tables()}
    assert {"carts", "sessions", "inventory"} <= set(tables) and tables["carts"]["row_count"] == 30
    cols = {c.name: c for c in (await conn.describe_table("carts")).columns}
    assert {"key", "store", "status", "items", "total", "channel"} <= set(cols)
    assert cols["items"].data_type == "integer" and "secondary index carts_store" in cols["store"].native_type


async def test_live_reads(conn) -> None:
    one = await conn.execute({"set": "carts", "key": "cust-0001"})
    assert one.rows == [{"key": "cust-0001", "channel": "web", "items": 2, "status": "open", "store": "boulder", "total": 49.0}]
    assert (await conn.execute({"set": "carts", "keys": ["cust-0001", "cust-0002", "missing"]})).row_count == 2
    denver = await conn.execute({"set": "carts", "where": {"bin": "store", "equals": "denver"}, "bins": ["status"]})
    assert denver.row_count == 10 and all(set(r) == {"key", "status"} for r in denver.rows)
    big = await conn.execute({"set": "carts", "where": {"bin": "items", "between": [4, 5]}})
    assert big.row_count == 12 and all(r["items"] >= 4 for r in big.rows)
    scan = await conn.execute({"set": "inventory"}, max_rows=5)
    assert scan.row_count == 5 and scan.truncated
    assert (await conn.read_rows("sessions", 5, offset=10)).row_count == 5


async def test_live_analyze_and_refusal(conn) -> None:
    env = await conn.analyze_column("carts", "status", top_n=2)
    assert env["row_count"] == 30 and env["top_values"][0] == {"value": "open", "count": 15}
    qty = await conn.analyze_column("inventory", "qty")
    assert qty["min"] == 5 and qty["max"] == 58 and qty["inferred_type"] == "numeric"
    with pytest.raises(AerospikeWriteRefused):
        await conn.execute({"set": "carts", "key": "cust-0001", "remove": True})
    assert (await conn.execute({"set": "carts", "key": "cust-0001"})).row_count == 1
