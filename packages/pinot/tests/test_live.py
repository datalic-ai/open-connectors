"""Live tests against a real Pinot cluster (the batch QuickStart).

Opt-in: run only with ``DATALIC_INTEGRATION=1`` and a cluster from
``examples/docker-compose.yml`` (or point PINOT_BROKER_HOST/PORT and
PINOT_CONTROLLER_HOST/PORT at your own). Uses the quickstart's
``baseballStats`` / ``airlineStats`` tables.
"""

from __future__ import annotations

import os

import pytest
from datalic_db_core.read_only import ReadOnlyViolationError

from datalic_pinot import PinotConnector

pytestmark = pytest.mark.skipif(
    os.environ.get("DATALIC_INTEGRATION") != "1",
    reason="live Pinot tests need DATALIC_INTEGRATION=1 and a running cluster",
)


@pytest.fixture
async def conn():
    c = PinotConnector({
        "broker_host": os.environ.get("PINOT_BROKER_HOST", "localhost"),
        "broker_port": int(os.environ.get("PINOT_BROKER_PORT", "8000")),
        "controller_host": os.environ.get("PINOT_CONTROLLER_HOST", "localhost"),
        "controller_port": int(os.environ.get("PINOT_CONTROLLER_PORT", "9000")),
    })
    yield c
    await c.disconnect()


async def test_live_connect_and_introspect(conn):
    assert await conn.test_connection() is True
    assert "Pinot" in await conn.get_version()
    assert "default" in await conn.list_schemas()
    names = [t["name"] for t in await conn.list_tables()]
    assert "baseballStats" in names
    s = await conn.describe_table("baseballStats")
    assert any(c.name == "playerName" for c in s.columns)
    assert s.row_count and s.row_count > 0
    print(f"\nLIVE pinot tables={names} baseballStats rows={s.row_count}")


async def test_live_execute_paging_and_truncation(conn):
    r = await conn.execute(
        'SELECT "playerName", SUM("homeRuns") AS hr FROM "baseballStats" '
        'GROUP BY "playerName" ORDER BY hr DESC LIMIT 5'
    )
    assert r.row_count == 5 and r.columns == ["playerName", "hr"]
    print(f"\nLIVE top home-run rows: {r.rows[:3]}")
    big = await conn.execute('SELECT "playerName" FROM "baseballStats"', max_rows=25)
    assert big.row_count == 25 and big.truncated is True  # not Pinot's default 10
    page = await conn.execute('SELECT "playerName", "yearID" FROM "baseballStats"',
                              max_rows=3, order_by="yearID", order_dir="desc", offset=2)
    assert page.row_count == 3
    rows = await conn.read_rows("baseballStats", limit=4, offset=4, order_by="playerName")
    assert rows.row_count == 4


async def test_live_counts_stats_explain(conn):
    total = await conn.count_rows("baseballStats")
    assert total > 0
    assert await conn.count_query(
        'SELECT "playerName" FROM "baseballStats" WHERE "yearID" > 2000 LIMIT 100000'
    ) > 0
    st = await conn.get_table_stats("baseballStats")
    assert st.row_count == total
    plan = await conn.explain('SELECT COUNT(*) FROM "baseballStats"')
    assert plan.plan_text
    db = await conn.get_database_stats()
    assert db.table_count >= 1


async def test_live_analyze_column(conn):
    env = await conn.analyze_column(table="baseballStats", column="homeRuns",
                                    where_clause='"yearID" > 1990', top_n=5,
                                    schema="default")
    assert env["row_count"] > 0 and env["inferred_type"] == "numeric"
    assert env["mean"] is not None
    cat = await conn.analyze_column(table="baseballStats", column="league", top_n=10)
    assert cat["top_values"]
    print(f"\nLIVE analyze homeRuns: rows={env['row_count']} mean={env['mean']:.2f} "
          f"stddev={env['stddev']} league top={cat['top_values'][:3]}")


async def test_live_guard_refuses_before_server(conn):
    with pytest.raises(ReadOnlyViolationError):
        await conn.execute('SET useMultistageEngine=true; SELECT 1 FROM "baseballStats"')
    with pytest.raises(ReadOnlyViolationError):
        await conn.execute('SELECT * FROM "baseballStats" OPTION(timeoutMs=1)')
