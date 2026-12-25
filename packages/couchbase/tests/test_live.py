"""Live Couchbase tests against the seeded example (opt-in).

Run with DATALIC_INTEGRATION=1, DATALIC_COUCHBASE_URL (management API) and
DATALIC_COUCHBASE_QUERY_URL (query service) pointing at the container from
examples/docker-compose.yml after examples/seed.py.
"""

from __future__ import annotations

import os

import pytest
from datalic_db_core.read_guard import ReadOnlyQueryError

from datalic_couchbase import CouchbaseConnector

pytestmark = pytest.mark.skipif(
    os.environ.get("DATALIC_INTEGRATION") != "1" or not os.environ.get("DATALIC_COUCHBASE_URL"),
    reason="live Couchbase not configured (DATALIC_INTEGRATION=1 + DATALIC_COUCHBASE_URL)",
)

KS = "`demo`.`inv`.`items`"


@pytest.fixture
async def conn():
    c = CouchbaseConnector({
        "mgmt_url": os.environ.get("DATALIC_COUCHBASE_URL", ""),
        "query_url": os.environ.get("DATALIC_COUCHBASE_QUERY_URL", "http://localhost:18093"),
        "username": os.environ.get("DATALIC_COUCHBASE_USER", "Administrator"),
        "password": os.environ.get("DATALIC_COUCHBASE_PASSWORD", "password"),
        "bucket": "demo",
        "scope": "inv",
        "scan_consistency": "request_plus",
    })
    await c.connect()
    yield c
    await c.disconnect()


async def test_connection_and_version(conn):
    assert await conn.test_connection() is True
    assert (await conn.get_version()).startswith("Couchbase 7.")


async def test_list_and_describe(conn):
    tables = await conn.list_tables()
    assert {"name": "items", "schema": "demo.inv", "fully_qualified": KS} in tables
    schema = await conn.describe_table("items", "demo.inv")
    cols = {c.name: c for c in schema.columns}
    assert schema.columns[0].name == "_id" and schema.columns[0].primary_key
    assert cols["price"].data_type == "float"
    assert cols["dims.w"].native_type == "integer"
    assert cols["note"].nullable is True
    assert schema.row_count == 120


async def test_execute_group_by(conn):
    resp = await conn.execute(
        f"SELECT d.kind, COUNT(*) AS n, SUM(d.price) AS total FROM {KS} AS d "
        "GROUP BY d.kind ORDER BY d.kind"
    )
    assert [r["kind"] for r in resp.rows] == ["a", "b", "c"]
    assert [r["n"] for r in resp.rows] == [40, 40, 40]


async def test_paging_cte_and_counts(conn):
    page = await conn.execute(f"SELECT META(d).id AS k, d.price FROM {KS} AS d",
                              max_rows=10, offset=5, order_by="price", order_dir="desc")
    assert page.row_count == 10 and page.truncated is True
    assert page.rows[0]["price"] == 172.5
    cte = await conn.execute(
        f"WITH cheap AS (SELECT RAW d.price FROM {KS} AS d WHERE d.price < 10) "
        "SELECT RAW c FROM cheap AS c"
    )
    assert cte.row_count == 6
    assert await conn.count_query(f"SELECT d.* FROM {KS} AS d WHERE d.kind = 'a'") == 40
    assert await conn.count_rows("items", "demo.inv") == 120
    rows = await conn.read_rows("items", limit=5, offset=115)
    assert rows.row_count == 5 and rows.rows[-1]["_id"] == "item::120"
    sample = await conn.sample("items", limit=3)
    assert sample.row_count == 3 and "_id" in sample.columns


async def test_unnest_and_any(conn):
    resp = await conn.execute(
        f"SELECT t, COUNT(*) AS n FROM {KS} AS d UNNEST d.tags AS t GROUP BY t ORDER BY t"
    )
    assert resp.row_count > 0
    anyq = await conn.count_query(
        f"SELECT RAW 1 FROM {KS} AS d WHERE ANY t IN d.tags SATISFIES t = 't0' END"
    )
    assert anyq == 72  # even ids carry t0 via i % 2, odd multiples of 5 via i % 5


async def test_analyze_numeric(conn):
    env = await conn.analyze_column("items", "price", where_clause="d.kind = 'a'", schema="demo.inv")
    assert env["row_count"] == 40 and env["null_count"] == 0
    assert env["inferred_type"] == "numeric" and env["schema_type"] == "number"
    assert env["min"] == 4.5 and env["max"] == 180.0
    assert env["mean"] is not None and env["stddev"] is not None


async def test_analyze_string_missing_vs_null(conn):
    env = await conn.analyze_column("items", "note")
    assert env["row_count"] == 120
    assert env["non_null_count"] == 96
    assert env["null_count"] == 24  # 12 explicit null + 12 missing
    assert env["inferred_type"] == "string"
    kind = await conn.analyze_column("items", "kind", top_n=3)
    assert kind["distinct_count"] == 3
    assert {v["value"] for v in kind["top_values"]} == {"a", "b", "c"}
    nested = await conn.analyze_column("items", "dims.h")
    assert nested["distinct_count"] == 4


async def test_metadata(conn):
    stats = await conn.get_database_stats()
    assert stats.table_count >= 2 and stats.extra["item_count"] >= 120
    ts = await conn.get_table_stats("items")
    assert ts.row_count == 120
    idx = await conn.get_indexes("items")
    assert any(i.primary for i in idx)
    plan = await conn.explain(f"SELECT d.kind FROM {KS} AS d WHERE d.kind = 'a'")
    assert plan.plan_json
    infer = await conn.execute(f"INFER {KS} WITH {{'sample_size': 20}}")
    assert infer.row_count >= 1
    scope = await conn.introspect_scope()
    assert any(o["name"] == "items" for o in scope["objects"])


async def test_writes_refused(conn):
    with pytest.raises(ReadOnlyQueryError):
        await conn.execute(f"DELETE FROM {KS}")
    with pytest.raises(ReadOnlyQueryError):
        await conn.execute(f"SELECT RAW 1; DELETE FROM {KS}")
    with pytest.raises(ReadOnlyQueryError):
        await conn.execute(f"UPSERT INTO {KS} (KEY, VALUE) VALUES ('x', {{}})")
    assert await conn.count_rows("items") == 120


async def test_server_side_readonly_flag(conn):
    """Even a write that slipped past the guard is refused by the query service."""
    assert conn._query is not None
    resp = await conn._query.post("/query/service", json={
        "statement": f"DELETE FROM {KS} WHERE META().id = 'item::001'", "readonly": True,
    })
    body = resp.json()
    assert body["status"] != "success"
    assert await conn.count_rows("items") == 120
