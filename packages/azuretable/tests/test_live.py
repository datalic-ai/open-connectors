"""Live tests against seeded Azurite (DATALIC_INTEGRATION=1).

Start: docker compose -f tests/fixtures/docker-compose.yml up -d, then
python tests/fixtures/seed.py (AZURITE_TABLE_PORT defaults to 50002).
"""
from __future__ import annotations

import os
import sys
from pathlib import Path

import pytest

from datalic_azuretable import AzureTableConnector, AzureTableWriteRefused

pytestmark = pytest.mark.skipif(os.environ.get("DATALIC_INTEGRATION") != "1", reason="needs the seeded Azurite fixture")


@pytest.fixture
async def conn():
    sys.path.insert(0, str(Path(__file__).parent / "fixtures"))
    from seed import connection_string

    c = AzureTableConnector({"connection_string": connection_string()})
    yield c
    await c.disconnect()


async def test_live_catalog(conn) -> None:
    assert await conn.test_connection()
    assert [t["name"] for t in await conn.list_tables()] == ["carts", "inventory", "sessions"]
    cols = {c.name: c for c in (await conn.describe_table("carts")).columns}
    assert cols["Items"].data_type == "integer" and cols["Total"].data_type == "float"
    assert cols["Opened"].data_type == "datetime" and cols["Status"].data_type == "string"


async def test_live_reads(conn) -> None:
    one = await conn.execute({"table": "carts", "partition_key": "boulder", "row_key": "cust-0001"})
    assert one.row_count == 1 and one.rows[0]["Status"] == "open" and one.rows[0]["Items"] == 2
    denver = await conn.execute({"table": "carts", "partition_key": "denver"})
    assert denver.row_count == 10 and all(r["PartitionKey"] == "denver" for r in denver.rows)
    big = await conn.execute({"table": "carts", "filter": "Items ge 4 and Status ne 'abandoned'", "select": ["Items", "Status"]})
    assert big.row_count > 0 and all(r["Items"] >= 4 and r["Status"] != "abandoned" for r in big.rows)
    recent = await conn.execute({"table": "carts", "filter": "Opened ge datetime'2026-11-03T00:00:00Z'"})
    assert recent.row_count == 10
    scoped = await conn.execute({"table": "inventory", "partition_key": "TENT-4P", "filter": "Qty gt 16"})
    assert [r["RowKey"] for r in scoped.rows] == ["wh-west"]
    page = await conn.read_rows("sessions", 5, offset=5)
    assert page.row_count == 5


async def test_live_analyze_and_refusal(conn) -> None:
    env = await conn.analyze_column("carts", "Status", top_n=2)
    assert env["row_count"] == 30 and env["top_values"][0] == {"value": "open", "count": 15}
    qty = await conn.analyze_column("inventory", "Qty", where_clause="PartitionKey ge 'S' and PartitionKey lt 'T'")
    assert qty["row_count"] == 2 and qty["min"] == 45 and qty["max"] == 48
    with pytest.raises(AzureTableWriteRefused):
        await conn.execute({"table": "carts", "partition_key": "denver", "row_key": "cust-0003", "delete_entity": True})
    assert (await conn.execute({"table": "carts", "partition_key": "denver", "row_key": "cust-0003"})).row_count == 1
