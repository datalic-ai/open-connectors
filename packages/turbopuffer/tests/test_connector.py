"""Connector behaviour against the in-memory fake (turbopuffer is cloud-only)."""

from __future__ import annotations

import inspect

import pytest
from datalic_db_core.read_only import ReadOnlyViolationError

from datalic_db_core import ANALYZE_COLUMN_PARAMS, DatabaseConnector, SupportsVectorSearch
from datalic_turbopuffer import TurbopufferConnector
from datalic_turbopuffer.read_guard import check_endpoint
from tests.fake_server import FakeTurbopuffer
from tests.sample_data import ARTICLES, DIM, PRODUCTS, embed


@pytest.fixture
def fake():
    return FakeTurbopuffer()


@pytest.fixture
async def conn(fake):
    c = TurbopufferConnector({"api_key": "tpuf_x", "region": "gcp-us-central1"},
                             transport=fake.transport())
    await c.connect()
    yield c
    await c.disconnect()


def test_protocols_and_base_url():
    c = TurbopufferConnector({"api_key": "k"})
    assert isinstance(c, DatabaseConnector) and isinstance(c, SupportsVectorSearch)
    assert c._base_url() == "https://gcp-us-central1.turbopuffer.com"
    params = inspect.signature(TurbopufferConnector.analyze_column).parameters
    assert all(p in params for p in ANALYZE_COLUMN_PARAMS)


async def test_connect_needs_key():
    with pytest.raises(ValueError, match="api_key"):
        await TurbopufferConnector({}).connect()


async def test_list_tables_pages_by_cursor(conn, fake):
    assert [t["name"] for t in await conn.list_tables()] == ["articles", "products"]
    assert fake.requests[-1][3]["cursor"] == "page2"


async def test_describe_table(conn):
    schema = await conn.describe_table("products")
    cols = {c.name: c for c in schema.columns}
    assert cols["id"].primary_key and cols["vector"].native_type == f"vector({DIM}, f32)"
    assert cols["price"].data_type == "float" and cols["tags"].data_type == "array"
    assert "full-text" in cols["name"].description
    assert schema.row_count == len(PRODUCTS)


async def test_execute_rows_and_order_by(conn, fake):
    resp = await conn.execute({"namespace": "products", "rank_by": ["price", "desc"],
                               "include_attributes": ["price"]}, max_rows=3)
    assert [r["id"] for r in resp.rows] == ["p04", "p02", "p01"] and resp.truncated
    await conn.execute({"namespace": "products", "rank_by": ["id", "asc"]}, max_rows=5000)
    assert fake.requests[-1][2]["top_k"] == 1200
    resp = await conn.execute({"namespace": "products", "aggregate_by": {"c": ["Count"]}})
    assert resp.rows == [{"c": len(PRODUCTS)}]
    with pytest.raises(ValueError, match="offset"):
        await conn.execute({"namespace": "products", "rank_by": ["id", "asc"]}, offset=5)
    with pytest.raises(ValueError, match="rank_by"):
        await conn.execute({"namespace": "products", "rank_by": ["id", "asc"]}, order_by="price")


async def test_grouped_aggregates_become_rows(conn):
    resp = await conn.execute({"namespace": "products", "group_by": ["category"], "top_k": 20,
                               "aggregate_by": {"count": ["Count"], "total": ["Sum", "price"]}})
    tents = next(r for r in resp.rows if r["category"] == "tents")
    assert tents == {"category": "tents", "count": 3, "total": 997.0}
    assert sum(r["count"] for r in resp.rows) == len(PRODUCTS) and not resp.truncated


async def test_refused_query_sends_nothing(conn, fake):
    before = len(fake.requests)
    with pytest.raises(ReadOnlyViolationError):
        await conn.execute({"namespace": "products", "upsert_rows": [{"id": "x"}],
                            "rank_by": ["id", "asc"]})
    with pytest.raises(ValueError, match="embed_text"):
        await conn.execute({"namespace": "products", "embed_text": "x"})
    assert len(fake.requests) == before


async def test_vector_search(conn, fake):
    resp = await conn.vector_search("products", embed("ultralight backpacking tent"), top_k=3,
                                    filter={"in_stock": True, "price": {"$lt": 400}})
    body = fake.requests[-1][2]
    assert body["rank_by"][:2] == ["vector", "ANN"] and body["top_k"] == 3
    assert body["filters"] == ["And", [["in_stock", "Eq", True], ["price", "Lt", 400]]]
    assert resp.rows[0]["id"] == "p01" and resp.rows[0]["score_kind"] == "distance"
    assert resp.rows[0]["_score"] <= resp.rows[1]["_score"] and "vector" not in resp.rows[0]
    with pytest.raises(ValueError):
        await conn.vector_search("products", [True])


async def test_analyze_column(conn):
    env = await conn.analyze_column("products", "brand", top_n=2, schema=None)
    assert env["row_count"] == len(PRODUCTS) and env["distinct_count"] == 6
    assert env["null_count"] == 0 and len(env["top_values"]) == 2
    num = await conn.analyze_column("products", "price", where_clause='["in_stock", "Eq", true]')
    assert num["row_count"] == 21 and num["min"] == 39.0 and num["max"] == 529.0
    nul = await conn.analyze_column("articles", "product_id")
    assert nul["null_count"] == 1
    with pytest.raises(ValueError):
        await conn.analyze_column("products", "vector")
    with pytest.raises(ValueError):
        await conn.analyze_column("products", "price", where_clause="price > 1")


async def test_metadata(conn):
    stats = await conn.get_database_stats()
    assert stats.table_count == 2 and stats.extra["approx_rows"] == len(PRODUCTS) + len(ARTICLES)
    assert await conn.count_rows("articles") == len(ARTICLES)
    assert (await conn.sample("products", 2)).rows[0]["id"] == "p01"
    assert (await conn.get_table_stats("products")).row_count == len(PRODUCTS)


async def test_every_request_was_a_read(conn, fake):
    await conn.list_tables()
    await conn.describe_table("products")
    await conn.vector_search("products", embed("boot"))
    await conn.analyze_column("products", "price")
    for method, path, _, _ in fake.requests:
        check_endpoint(method, path)
