"""Live tests against the seeded Firestore emulator (examples/).

Opt-in: DATALIC_INTEGRATION=1 and DATALIC_FIRESTORE_URL=<emulator host:port>.
Skipped otherwise.
"""

from __future__ import annotations

import os

import pytest
from datalic_db_core.read_guard import ReadOnlyQueryError

from datalic_firestore import FirestoreConnector

URL = os.environ.get("DATALIC_FIRESTORE_URL")
pytestmark = pytest.mark.skipif(
    os.environ.get("DATALIC_INTEGRATION") != "1" or not URL,
    reason="live Firestore emulator not configured (DATALIC_INTEGRATION=1, DATALIC_FIRESTORE_URL)",
)


@pytest.fixture
async def conn():
    c = FirestoreConnector({"project_id": "datalic-emulator", "emulator_host": URL})
    await c.connect()
    yield c
    await c.disconnect()


async def test_connection_and_catalog(conn):
    assert await conn.test_connection() is True
    names = [t["name"] for t in await conn.list_tables()]
    assert {"items", "settings"} <= set(names)
    schema = await conn.describe_table("items")
    cols = {c.name: c for c in schema.columns}
    assert cols["_id"].primary_key
    assert cols["amount"].native_type == "double"
    assert cols["source.system"].native_type == "string"
    assert schema.row_count == 40


async def test_native_read_and_aggregate(conn):
    res = await conn.execute({
        "collection": "items", "where": [["kind", "==", "beta"], ["quantity", ">=", 2]],
        "order_by": [["quantity", "desc"]], "limit": 5,
    })
    assert res.row_count == 5
    assert all(r["kind"] == "beta" for r in res.rows)
    agg = await conn.execute({
        "collection": "items",
        "aggregate": {"n": {"count": None}, "total": {"sum": "quantity"}, "mean": {"avg": "amount"}},
    })
    assert agg.rows[0]["n"] == 40
    assert agg.rows[0]["total"] == sum(i % 7 for i in range(1, 41))
    grp = await conn.execute({"collection": "notes", "collection_group": True})
    assert grp.row_count == 5


async def test_or_filter(conn):
    res = await conn.execute({
        "collection": "items",
        "where": {"or": [["quantity", "==", 0], ["label", "==", "item-001"]]},
    })
    assert res.row_count == 6


async def test_browse(conn):
    page = await conn.read_rows("items", limit=5, offset=5)
    assert [r["_id"] for r in page.rows][0] == "item-006"
    assert (await conn.sample("items", 3)).row_count == 3
    assert await conn.count_rows("items") == 40
    assert await conn.count_query({"collection": "items", "where": [["active", "==", False]]}) == 10
    truncated = await conn.execute({"collection": "items"}, max_rows=7)
    assert truncated.row_count == 7 and truncated.truncated


async def test_analyze_numeric(conn):
    env = await conn.analyze_column("items", "amount")
    assert env["row_count"] == 40
    assert env["non_null_count"] == 36
    assert env["min"] == 2.5 and env["max"] == 97.5
    assert env["mean"] is not None and env["stddev"] is not None
    assert env["inferred_type"] == "numeric"


async def test_analyze_string_with_where(conn):
    env = await conn.analyze_column("items", "kind", where_clause='[["active", "==", true]]')
    assert env["row_count"] == 30
    assert env["distinct_count"] == 3
    assert env["inferred_type"] == "string"


async def test_stats(conn):
    stats = await conn.get_database_stats()
    assert stats.table_count >= 2
    assert (await conn.get_table_stats("items")).row_count == 40


async def test_write_refused_before_server(conn):
    with pytest.raises(ReadOnlyQueryError):
        await conn.execute({"collection": "items", "delete": True})
    assert await conn.count_rows("items") == 40
