"""Opt-in live test against a real MotherDuck account (cloud-only service).

Skipped unless DATALIC_LIVE_MOTHERDUCK=1 and MOTHERDUCK_TOKEN are set. Use a
read-scaling (read-only) token. Reads only the shared ``sample_data``
database every MotherDuck account has; it creates nothing.

Run: DATALIC_LIVE_MOTHERDUCK=1 MOTHERDUCK_TOKEN=... ../.venv/bin/python -m pytest tests/test_live_motherduck.py -q
"""

from __future__ import annotations

import os

import pytest
from datalic_db_core.read_only import ReadOnlyViolationError

from datalic_duckdb import MotherDuckConnector

pytestmark = pytest.mark.skipif(
    not (os.environ.get("DATALIC_LIVE_MOTHERDUCK") == "1" and os.environ.get("MOTHERDUCK_TOKEN")),
    reason="DATALIC_LIVE_MOTHERDUCK=1 / MOTHERDUCK_TOKEN not set",
)


@pytest.fixture
async def md():
    c = MotherDuckConnector({"database": "sample_data", "token": os.environ["MOTHERDUCK_TOKEN"],
                             "schema": "nyc"})
    yield c
    await c.disconnect()


async def test_live_introspection(md):
    assert await md.test_connection() is True
    assert "sample_data" in await md.list_catalogs()
    assert {"nyc", "hn"} <= set(await md.list_schemas())
    assert "taxi" in [t["name"] for t in await md.list_tables("nyc")]
    desc = await md.describe_table("taxi", "nyc")
    names = [c.name for c in desc.columns]
    assert {"tpep_pickup_datetime", "fare_amount", "passenger_count"} <= set(names)
    assert desc.row_count and desc.row_count > 1_000_000


async def test_live_reads_are_ordered_and_capped(md):
    r = await md.execute('SELECT "by", COUNT(*) AS n FROM hn.hacker_news WHERE "by" IS NOT NULL '
                         'GROUP BY 1 ORDER BY 2 DESC LIMIT 5')
    counts = [row["n"] for row in r.rows]
    assert r.row_count == 5 and counts == sorted(counts, reverse=True)
    assert r.database_type == "motherduck"
    big = await md.execute("SELECT * FROM nyc.taxi", max_rows=10)
    assert big.row_count == 10 and big.truncated is True
    page = await md.read_rows("taxi", limit=3, order_by="fare_amount", order_dir="desc")
    fares = [row["fare_amount"] for row in page.rows]
    assert fares == sorted(fares, reverse=True)


@pytest.mark.parametrize("sql", [
    "CREATE TABLE x AS SELECT 1",
    "DELETE FROM nyc.taxi",
    "SELECT * FROM read_csv('/etc/passwd')",
    "ATTACH 'md:other'",
])
async def test_live_writes_refused(md, sql):
    with pytest.raises(ReadOnlyViolationError):
        await md.execute(sql)
