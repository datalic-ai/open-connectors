"""Live tests against the seeded example CouchDB (examples/docker-compose.yml + seed.py).

Opt-in: DATALIC_INTEGRATION=1 and DATALIC_COUCHDB_URL (credentials may sit in
the URL's userinfo, e.g. http://reader:reader@localhost:15984). Skipped otherwise.
"""

from __future__ import annotations

import os
from urllib.parse import urlsplit

import pytest
from datalic_db_core.read_only import ReadOnlyViolationError
from datalic_db_core.read_guard import ReadOnlyQueryError

from datalic_couchdb import CouchDBConnector

URL = os.environ.get("DATALIC_COUCHDB_URL", "")
pytestmark = pytest.mark.skipif(
    os.environ.get("DATALIC_INTEGRATION") != "1" or not URL,
    reason="live CouchDB not configured (DATALIC_INTEGRATION=1 + DATALIC_COUCHDB_URL)",
)


@pytest.fixture
async def conn():
    parts = urlsplit(URL)
    host = parts.hostname + (f":{parts.port}" if parts.port else "")
    c = CouchDBConnector({
        "url": f"{parts.scheme}://{host}",
        "username": parts.username or "", "password": parts.password or "",
        "databases": ["items"],
    })
    await c.connect()
    yield c
    await c.disconnect()


async def test_connection_version_and_listing(conn):
    assert await conn.test_connection() is True
    assert (await conn.get_version()).startswith("CouchDB 3")
    assert [t["name"] for t in await conn.list_tables()] == ["items"]


async def test_describe_and_counts(conn):
    schema = await conn.describe_table("items")
    cols = {c.name: c for c in schema.columns}
    assert cols["_id"].primary_key
    assert {"score", "status", "active", "meta.group"} <= set(cols)
    assert await conn.count_rows("items") == 48


async def test_mango_find_with_paging_and_sort(conn):
    resp = await conn.execute(
        {"database": "items", "selector": {"status": "open"}, "fields": ["_id", "score"]},
        max_rows=5, order_by="score", order_dir="desc",
    )
    assert resp.row_count == 5 and resp.truncated is True and resp.next_cursor
    scores = [r["score"] for r in resp.rows]
    assert scores == sorted(scores, reverse=True)
    nxt = await conn.execute(
        {"database": "items", "selector": {"status": "open"}, "fields": ["_id", "score"]},
        max_rows=5, order_by="score", order_dir="desc", cursor=resp.next_cursor,
    )
    assert not {r["_id"] for r in nxt.rows} & {r["_id"] for r in resp.rows}


async def test_view_read_aggregates(conn):
    resp = await conn.execute({"database": "items", "view": "stats/by_status",
                               "params": {"group": True}})
    assert {r["key"]: r["value"] for r in resp.rows} == {"open": 16, "closed": 16, "pending": 16}


async def test_sample_read_rows_and_explain(conn):
    assert (await conn.sample("items", 3)).row_count == 3
    page = await conn.read_rows("items", limit=10, offset=40)
    assert page.row_count == 8 and page.rows[0]["_id"] == "item-040"
    plan = await conn.explain({"database": "items", "selector": {"score": {"$gt": 10}}})
    assert plan.plan_json["index"]["name"] == "by_score"


async def test_analyze_column_numeric_and_string(conn):
    num = await conn.analyze_column("items", "score")
    assert num["row_count"] == 48 and num["inferred_type"] == "numeric"
    assert num["min"] == 0 and num["max"] == 117.5
    s = await conn.analyze_column("items", "status", where_clause='{"active": true}', top_n=3)
    assert s["distinct_count"] == 3 and s["row_count"] == 36
    nested = await conn.analyze_column("items", "meta.group")
    assert nested["null_count"] == 8


async def test_stats_and_indexes(conn):
    stats = await conn.get_database_stats()
    assert stats.table_count == 1 and stats.version.startswith("CouchDB")
    names = {i.name for i in await conn.get_indexes("items")}
    assert {"_all_docs", "by_score"} <= names
    assert (await conn.get_table_stats("items")).row_count >= 48


async def test_writes_are_refused_before_the_server(conn):
    with pytest.raises(ReadOnlyQueryError):
        await conn.execute({"database": "items", "docs": [{"_id": "evil"}]})
    with pytest.raises(ReadOnlyViolationError):
        conn.enforce_read_only({"database": "_users", "selector": {}})
    assert await conn.count_rows("items") == 48
