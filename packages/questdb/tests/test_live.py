"""Live QuestDB tests against the seeded example (opt-in).

Run with DATALIC_INTEGRATION=1 and DATALIC_QUESTDB_URL pointing at the
container from examples/docker-compose.yml after examples/seed.py.
"""

from __future__ import annotations

import os

import pytest
from datalic_db_core.read_guard import ReadOnlyQueryError

from datalic_questdb import QuestDBConnector

pytestmark = pytest.mark.skipif(
    os.environ.get("DATALIC_INTEGRATION") != "1" or not os.environ.get("DATALIC_QUESTDB_URL"),
    reason="live QuestDB not configured (DATALIC_INTEGRATION=1 + DATALIC_QUESTDB_URL)",
)


@pytest.fixture
async def conn():
    c = QuestDBConnector({"url": os.environ.get("DATALIC_QUESTDB_URL", "")})
    await c.connect()
    yield c
    await c.disconnect()


async def test_connection(conn):
    assert await conn.test_connection() is True
    assert (await conn.get_version()).startswith("QuestDB ")


async def test_list_and_describe(conn):
    names = [t["name"] for t in await conn.list_tables()]
    assert "readings" in names
    schema = await conn.describe_table("readings")
    cols = {c.name: c for c in schema.columns}
    assert cols["ts"].data_type == "datetime"
    assert cols["sensor"].native_type == "SYMBOL"
    assert schema.row_count == 200


async def test_sample_by_and_latest_on(conn):
    resp = await conn.execute(
        "SELECT ts, sensor, avg(value) AS v FROM readings SAMPLE BY 1d ALIGN TO CALENDAR",
        max_rows=500,
    )
    assert resp.row_count > 0
    latest = await conn.execute("SELECT * FROM readings LATEST ON ts PARTITION BY sensor")
    assert latest.row_count == 3


async def test_paging_and_counts(conn):
    page = await conn.execute("SELECT * FROM readings", max_rows=50, offset=10)
    assert page.row_count == 50 and page.truncated is True
    # Storage order is the designated timestamp, i.e. x = 1..200; value = x * 1.5.
    assert page.rows[0]["value"] == 11 * 1.5 and page.rows[-1]["value"] == 60 * 1.5
    first = await conn.execute("SELECT * FROM readings", max_rows=2)
    assert [r["value"] for r in first.rows] == [1.5, 3.0]
    tail = await conn.execute("SELECT * FROM readings", max_rows=50, offset=190)
    assert tail.row_count == 10 and tail.truncated is False
    ordered = await conn.execute("SELECT * FROM readings", max_rows=3, order_by="value", order_dir="desc")
    assert ordered.rows[0]["value"] == 300.0
    assert await conn.count_rows("readings") == 200
    assert await conn.count_query("SELECT * FROM readings WHERE sensor = 'a'") == 66
    rows = await conn.read_rows("readings", limit=5, offset=195)
    assert rows.row_count == 5
    assert rows.rows[0]["value"] == 196 * 1.5
    sample = await conn.sample("readings", limit=4)
    assert sample.row_count == 4


async def test_analyze_numeric(conn):
    env = await conn.analyze_column("readings", "value", where_clause="sensor = 'a'")
    assert env["row_count"] == 66
    assert env["inferred_type"] == "numeric"
    assert env["min"] == 4.5 and env["max"] == 297.0
    assert env["mean"] is not None and env["stddev"] is not None


async def test_analyze_string(conn):
    env = await conn.analyze_column("readings", "note", top_n=5)
    assert env["row_count"] == 200
    assert env["null_count"] == 40
    assert env["inferred_type"] == "string"
    env2 = await conn.analyze_column("readings", "sensor")
    assert env2["distinct_count"] == 3
    assert {v["value"] for v in env2["top_values"]} == {"a", "b", "c"}


async def test_stats(conn):
    db = await conn.get_database_stats()
    assert db.table_count >= 1
    ts = await conn.get_table_stats("readings")
    assert ts.row_count == 200
    plan = await conn.explain("SELECT * FROM readings WHERE sensor = 'a'")
    assert plan.plan_text


async def test_write_refused_before_server(conn):
    with pytest.raises(ReadOnlyQueryError):
        await conn.execute("INSERT INTO readings VALUES (now(), 'z', 1.0, true, 'x')")
    with pytest.raises(ReadOnlyQueryError):
        await conn.execute("SELECT 1; DROP TABLE readings")
    assert await conn.count_rows("readings") == 200
