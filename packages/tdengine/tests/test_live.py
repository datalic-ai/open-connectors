"""Live tests against the seeded fixture (DATALIC_INTEGRATION=1, see tests/fixtures)."""
from __future__ import annotations

import os

import pytest

from datalic_tdengine import TDengineConnector, TDengineWriteRefused

pytestmark = pytest.mark.skipif(os.environ.get("DATALIC_INTEGRATION") != "1",
                                reason="needs the seeded TDengine fixture")
URL = os.environ.get("TDENGINE_URL", "http://127.0.0.1:56041")


@pytest.fixture
async def conn():
    c = TDengineConnector({"url": URL, "database": "shop", "username": "datalic_ro", "password": "ReadOnly_1"})
    yield c
    await c.disconnect()


async def test_live_catalog(conn: TDengineConnector) -> None:
    assert (await conn.get_version()).startswith("TDengine 3.")
    assert [(t["name"], t["type"]) for t in await conn.list_tables()] == [
        ("api_latency", "SUPER TABLE"), ("sensors", "SUPER TABLE"), ("stock_levels", "TABLE")]
    cols = {c.name: c.native_type for c in (await conn.describe_table("sensors")).columns}
    assert cols["ts"] == "TIMESTAMP" and cols["zone"].endswith("· tag") and cols["temperature"] == "FLOAT"
    scope = await conn.introspect_scope()
    assert scope["databases"] == [{"name": "shop", "schema_count": 1, "table_count": 3}]


async def test_live_reads(conn: TDengineConnector) -> None:
    assert await conn.count_rows("sensors") == 360
    page = await conn.read_rows("sensors", 5, offset=5)
    assert page.row_count == 5
    r = await conn.execute("SELECT _wstart, warehouse, AVG(temperature) AS t FROM sensors "
                           "PARTITION BY warehouse INTERVAL(30m)")
    assert {x["warehouse"] for x in r.rows} == {"dub-1", "cork-2", "gal-3"}
    capped = await conn.execute("SELECT * FROM api_latency", max_rows=7)
    assert capped.row_count == 7 and capped.truncated
    assert (await conn.execute("SHOW STABLES")).row_count == 2


async def test_live_profile(conn: TDengineConnector) -> None:
    env = await conn.analyze_column("sensors", "zone")
    assert env["distinct_count"] == 3 and env["top_values"][0] == {"value": "ambient", "count": 180}
    num = await conn.analyze_column("api_latency", "latency_ms", where_clause="route = '/api/checkout'")
    assert num["row_count"] == 240 and 280 < num["min"] < num["max"] < 800
    st = await conn.analyze_column("api_latency", "status")
    assert {p["value"] for p in st["top_values"]} == {200, 500}


async def test_live_refusals_and_server_side_read_only(conn: TDengineConnector) -> None:
    for bad in ("DROP DATABASE shop", "INSERT INTO shop.stock_levels VALUES (NOW, 'x', 'y', 1)",
                "SELECT * FROM sensors; DROP TABLE sensors"):
        with pytest.raises(TDengineWriteRefused):
            await conn.execute(bad)
    assert await conn.count_rows("stock_levels") == 30
