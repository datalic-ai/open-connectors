"""Live tests against the seeded Cosmos DB emulator (examples/).

Opt-in: DATALIC_INTEGRATION=1 and DATALIC_COSMOSDB_URL=<emulator endpoint>.
Skipped otherwise.
"""

from __future__ import annotations

import os

import pytest
from datalic_db_core.read_guard import ReadOnlyQueryError

from datalic_cosmosdb import CosmosDBConnector

URL = os.environ.get("DATALIC_COSMOSDB_URL")
pytestmark = pytest.mark.skipif(
    os.environ.get("DATALIC_INTEGRATION") != "1" or not URL,
    reason="live Cosmos emulator not configured (DATALIC_INTEGRATION=1, DATALIC_COSMOSDB_URL)",
)
EMULATOR_KEY = (
    "C2y6yDjf5/R+ob0N8A7Cgv30VRDJIWEHLM+4QDU5DE2nQ9nDuVTqobD4b8mGGyPMbIZnqyMsEcaGQy67XIw/Jw=="
)


@pytest.fixture
async def conn():
    c = CosmosDBConnector({
        "endpoint": URL, "key": EMULATOR_KEY, "database": "datalic",
        "verify_tls": False, "endpoint_discovery": False,
    })
    await c.connect()
    yield c
    await c.disconnect()


async def test_connection_and_catalog(conn):
    assert await conn.test_connection() is True
    names = [t["name"] for t in await conn.list_tables()]
    assert {"items", "settings"} <= set(names)
    schema = await conn.describe_table("items")
    cols = {c.name: c for c in schema.columns}
    assert [c.name for c in schema.columns[:2]] == ["id", "kind"]
    assert cols["kind"].primary_key
    assert cols["source.system"].native_type == "string"
    assert schema.row_count == 40


async def test_native_reads(conn):
    res = await conn.execute({
        "container": "items",
        "query": "SELECT TOP 5 c.id, c.quantity FROM c WHERE c.kind = @k ORDER BY c.quantity DESC",
        "parameters": [{"name": "@k", "value": "beta"}],
    })
    assert res.row_count == 5
    total = await conn.execute({"container": "items", "query": "SELECT VALUE COUNT(1) FROM c"})
    assert total.rows == [{"value": 40}]
    joined = await conn.execute({
        "container": "items",
        "query": "SELECT c.id, t FROM c JOIN t IN c.tags WHERE t = 't3'",
    })
    assert joined.row_count == 20
    paged = await conn.execute({"container": "items", "query": "SELECT * FROM c"},
                               max_rows=7, offset=3)
    assert paged.row_count == 7 and paged.truncated


async def test_browse(conn):
    page = await conn.read_rows("items", limit=5, offset=5)
    assert page.rows[0]["id"] == "item-006"
    assert (await conn.sample("items", 3)).row_count == 3
    assert await conn.count_rows("items") == 40


async def test_analyze_numeric(conn):
    env = await conn.analyze_column("items", "amount")
    assert env["row_count"] == 40 and env["non_null_count"] == 36
    assert env["min"] == 2.5 and env["max"] == 97.5
    assert env["mean"] is not None and env["stddev"] is not None
    assert env["inferred_type"] == "numeric"


async def test_analyze_string_with_where(conn):
    env = await conn.analyze_column("items", "kind", where_clause="c.active = true")
    assert env["row_count"] == 30
    assert env["distinct_count"] == 3
    assert sum(t["count"] for t in env["top_values"]) == 30


async def test_stats(conn):
    assert (await conn.get_database_stats()).table_count >= 2
    assert (await conn.get_table_stats("items")).row_count == 40
    assert "Cosmos DB" in await conn.get_version()


async def test_write_refused_before_server(conn):
    with pytest.raises(ReadOnlyQueryError):
        await conn.execute({"container": "items", "query": "DELETE FROM c"})
    assert await conn.count_rows("items") == 40
