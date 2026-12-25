"""Live tests against a REAL Cloud Firestore project, signed in with a user
OAuth access token (the "Sign in with Google" path).

Opt-in: DATALIC_LIVE_FIRESTORE=1, DATALIC_FIRESTORE_PROJECT=<test project>,
DATALIC_FIRESTORE_TOKEN=<access token>. The project must hold the data written
by ``examples/seed_live.py``. Skipped otherwise.
"""

from __future__ import annotations

import os

import pytest
from datalic_db_core.read_guard import ReadOnlyQueryError

from datalic_firestore import FirestoreConnector

PROJECT = os.environ.get("DATALIC_FIRESTORE_PROJECT")
TOKEN = os.environ.get("DATALIC_FIRESTORE_TOKEN")
pytestmark = pytest.mark.skipif(
    os.environ.get("DATALIC_LIVE_FIRESTORE") != "1" or not PROJECT or not TOKEN,
    reason="live Firestore not configured (DATALIC_LIVE_FIRESTORE=1, "
           "DATALIC_FIRESTORE_PROJECT, DATALIC_FIRESTORE_TOKEN)",
)


@pytest.fixture
async def conn():
    c = FirestoreConnector({"project_id": PROJECT, "access_token": TOKEN})
    await c.connect()
    yield c
    await c.disconnect()


async def test_token_login_lists_and_describes(conn):
    assert await conn.test_connection() is True
    names = {t["name"] for t in await conn.list_tables()}
    assert {"customers", "orders", "products"} <= names
    schema = await conn.describe_table("orders")
    cols = {c.name: c.native_type for c in schema.columns}
    assert cols["created_at"] == "timestamp"
    assert cols["customer"] == "reference"
    assert cols["items"] == "array"
    assert cols["total"] == "double"
    assert schema.row_count == 120
    customers = {c.name: c for c in (await conn.describe_table("customers")).columns}
    assert customers["address.city"].native_type == "string"
    assert customers["phone"].nullable


async def test_reads_filters_and_counts(conn):
    res = await conn.execute({
        "collection": "orders", "where": [["total", ">", 100]],
        "order_by": [["total", "desc"]], "limit": 5,
    })
    totals = [r["total"] for r in res.rows]
    assert len(totals) == 5 and totals == sorted(totals, reverse=True)
    assert res.rows[0]["customer"].startswith("customers/")
    assert isinstance(res.rows[0]["items"], list)
    nested = await conn.execute({
        "collection": "customers", "where": [["address.city", "==", "Dublin"]],
    })
    assert nested.row_count == 10
    assert await conn.count_rows("orders") == 120
    assert await conn.count_query({"collection": "orders", "where": [["status", "==", "paid"]]}) == 48
    agg = await conn.execute({
        "collection": "orders",
        "aggregate": {"n": {"count": None}, "rev": {"sum": "total"}},
    })
    assert agg.rows[0]["n"] == 120 and agg.rows[0]["rev"] > 0
    capped = await conn.execute({"collection": "orders"}, max_rows=10)
    assert capped.row_count == 10 and capped.truncated


async def test_array_contains_and_timestamp_filters(conn):
    tagged = await conn.execute({
        "collection": "products", "where": [["tags", "array-contains", "featured"]],
    })
    assert tagged.row_count == 6
    since = await conn.count_query({
        "collection": "orders",
        "where": [["created_at", ">=", {"$timestamp": "2026-04-01T00:00:00Z"}]],
    })
    assert 0 < since < 120


async def test_browse_and_analyze(conn):
    page = await conn.read_rows("orders", limit=3, offset=2)
    assert [r["_id"] for r in page.rows] == ["o0003", "o0004", "o0005"]
    env = await conn.analyze_column("orders", "total")
    assert env["row_count"] == 120 and env["inferred_type"] == "numeric"
    assert env["min"] <= env["mean"] <= env["max"]


async def test_writes_refused_before_the_api(conn):
    for bad in ({"collection": "orders", "delete": True},
                {"collection": "orders", "set": {"a": 1}},
                "db.collection('orders').doc('x').delete()"):
        with pytest.raises(ReadOnlyQueryError):
            await conn.execute(bad)
    assert await conn.count_rows("orders") == 120
