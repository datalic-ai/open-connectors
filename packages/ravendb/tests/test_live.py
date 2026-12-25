"""Live tests against the seeded example RavenDB (examples/docker-compose.yml + seed.py).

Opt-in: DATALIC_INTEGRATION=1 and DATALIC_RAVENDB_URL. Skipped otherwise.
"""

from __future__ import annotations

import os

import pytest
from datalic_db_core.read_only import ReadOnlyViolationError
from datalic_db_core.read_guard import ReadOnlyQueryError

from datalic_ravendb import RavenDBConnector

URL = os.environ.get("DATALIC_RAVENDB_URL", "")
pytestmark = pytest.mark.skipif(
    os.environ.get("DATALIC_INTEGRATION") != "1" or not URL,
    reason="live RavenDB not configured (DATALIC_INTEGRATION=1 + DATALIC_RAVENDB_URL)",
)


@pytest.fixture
async def conn():
    c = RavenDBConnector({"url": URL, "database": os.environ.get("DATALIC_RAVENDB_DB", "datalic")})
    await c.connect()
    yield c
    await c.disconnect()


async def test_connection_version_and_listing(conn):
    assert await conn.test_connection() is True
    assert (await conn.get_version()).startswith("RavenDB ")
    assert [t["name"] for t in await conn.list_tables()] == ["Groups", "Items"]


async def test_describe_and_counts(conn):
    schema = await conn.describe_table("Items")
    cols = {c.name: c for c in schema.columns}
    assert cols["@id"].primary_key
    assert {"Score", "Status", "Active", "Meta.Group"} <= set(cols)
    assert schema.row_count == 48
    assert await conn.count_rows("Items") == 48
    assert await conn.count_query("from Items where Status = 'open'") == 16


async def test_rql_read_with_sort_and_paging(conn):
    resp = await conn.execute("from Items where Status = 'open' select Score",
                              max_rows=5, order_by="Score", order_dir="desc")
    assert resp.row_count == 5 and resp.truncated is True and resp.total_row_count == 16
    scores = [r["Score"] for r in resp.rows]
    assert scores == sorted(scores, reverse=True)
    page2 = await conn.execute("from Items where Status = 'open' select Score",
                               max_rows=5, offset=5, order_by="Score", order_dir="desc")
    assert page2.rows[0]["Score"] <= scores[-1]


async def test_group_by_aggregation(conn):
    resp = await conn.execute(
        "from Items group by Status select key() as Status, count() as n")
    assert {r["Status"]: r["n"] for r in resp.rows} == {"open": 16, "closed": 16, "pending": 16}


async def test_sample_and_read_rows(conn):
    assert (await conn.sample("Items", 3)).row_count == 3
    page = await conn.read_rows("Items", limit=10, offset=40)
    assert page.row_count == 8 and page.rows[0]["@id"] == "items/040"


async def test_analyze_column_numeric_string_nested_and_where(conn):
    num = await conn.analyze_column("Items", "Score")
    assert num["row_count"] == 48 and num["inferred_type"] == "numeric"
    assert num["min"] == 0 and num["max"] == 117.5
    s = await conn.analyze_column("Items", "Status", top_n=3)
    assert s["distinct_count"] == 3 and s["null_count"] == 0
    nested = await conn.analyze_column("Items", "Meta.Group")
    assert nested["null_count"] == 8 and nested["distinct_count"] == 5
    filtered = await conn.analyze_column("Items", "Status", where_clause="Active = true")
    assert filtered["row_count"] == 36 and filtered["distinct_count"] == 3


async def test_stats(conn):
    stats = await conn.get_database_stats()
    assert stats.table_count == 2 and stats.extra["documents"] == 51


async def test_writes_are_refused_before_the_server(conn):
    with pytest.raises(ReadOnlyQueryError):
        await conn.execute("from Items update { this.Score = 0; }")
    with pytest.raises(ReadOnlyQueryError):
        await conn.execute("from Items as i select { s: i.Score }")
    with pytest.raises(ReadOnlyViolationError):
        conn.enforce_read_only("declare function f(x) { return x; } from Items as i select f(i)")
    resp = await conn.execute("from Items where Score = 0")
    assert resp.row_count == 1  # nothing was patched
