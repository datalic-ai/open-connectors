"""Connector behaviour against an in-memory fake server."""

from __future__ import annotations

import inspect

import httpx
import pytest
from datalic_db_core.read_only import ReadOnlyViolationError

from datalic_db_core import ANALYZE_COLUMN_PARAMS, DatabaseConnector, SupportsVectorSearch
from datalic_typesense import TypesenseConnector
from datalic_typesense.connector import TypesenseError
from datalic_typesense.read_guard import check_endpoint
from tests.fake_server import FakeTypesense
from tests.sample_data import ARTICLES, PRODUCTS, embed


@pytest.fixture
def fake():
    return FakeTypesense()


@pytest.fixture
async def conn(fake):
    c = TypesenseConnector({"url": "http://ts.test", "api_key": "k"},
                           transport=fake.transport())
    await c.connect()
    yield c
    await c.disconnect()


def test_satisfies_protocols():
    c = TypesenseConnector({})
    assert isinstance(c, DatabaseConnector) and isinstance(c, SupportsVectorSearch)
    params = inspect.signature(TypesenseConnector.analyze_column).parameters
    assert all(p in params for p in ANALYZE_COLUMN_PARAMS)


async def test_key_header_is_sent(conn, fake):
    assert conn._client.headers["X-TYPESENSE-API-KEY"] == "k"


async def test_list_and_describe(conn):
    assert [t["name"] for t in await conn.list_tables()] == ["articles", "products"]
    schema = await conn.describe_table("products")
    cols = {c.name: c for c in schema.columns}
    assert cols["id"].primary_key
    assert cols["price"].data_type == "float" and "facet" in cols["price"].description
    assert cols["tags"].data_type == "array"
    assert cols["embedding"].native_type == "vector(64, cosine)"
    assert schema.row_count == len(PRODUCTS)
    art = await conn.describe_table("articles")
    assert {c.name: c for c in art.columns}["product_id"].nullable


async def test_list_tables_falls_back_for_a_search_only_key(fake):
    def handler(request):
        if request.url.path == "/collections":
            return httpx.Response(401, json={"message": "Forbidden"})
        return fake.handle(request)

    c = TypesenseConnector({"url": "http://t", "collections": ["products"]},
                           transport=httpx.MockTransport(handler))
    assert [t["name"] for t in await c.list_tables()] == ["products"]


async def test_search_goes_through_multi_search(conn, fake):
    resp = await conn.execute({"collection": "products", "q": "*"}, max_rows=3)
    method, path, body = fake.requests[-1]
    assert (method, path) == ("POST", "/multi_search")
    assert body == {"searches": [{"collection": "products", "q": "*", "per_page": 3}]}
    assert resp.row_count == 3 and resp.truncated and resp.total_row_count == len(PRODUCTS)
    assert "_text_match" in resp.columns


async def test_per_page_is_capped_at_250(conn, fake):
    await conn.execute({"collection": "products", "q": "*"}, max_rows=5000)
    assert fake.requests[-1][2]["searches"][0]["per_page"] == 250


async def test_facets_become_rows(conn):
    resp = await conn.execute({"collection": "products", "q": "*", "per_page": 0,
                               "facet_by": "category,price"})
    cats = {r["value"]: r["count"] for r in resp.rows if r["facet"] == "category" and "value" in r}
    assert cats["tents"] == 3
    price = next(r for r in resp.rows if r["facet"] == "price" and "min" in r)
    assert price["min"] == 39.0 and price["max"] == 529.0
    assert resp.truncated is False


async def test_grouped_hits_become_rows(conn, fake):
    fake.next_result = {"found": 2, "grouped_hits": [
        {"group_key": ["tents"], "found": 3, "hits": [{"document": {"id": "p01"}}]}]}
    resp = await conn.execute({"collection": "products", "q": "*", "group_by": "category"})
    assert resp.rows == [{"group.category": "tents", "group_found": 3, "id": "p01"}]


async def test_order_by_and_offset(conn, fake):
    await conn.execute({"collection": "products", "q": "*"}, order_by="price",
                       order_dir="desc", offset=10, max_rows=5)
    s = fake.requests[-1][2]["searches"][0]
    assert s["sort_by"] == "price:desc" and s["offset"] == 10 and s["limit"] == 5
    assert "per_page" not in s
    with pytest.raises(ValueError):
        await conn.execute({"collection": "products", "q": "*"}, order_by="x", order_dir="up")


async def test_per_search_error_raises(conn):
    with pytest.raises(TypesenseError):
        await conn.execute({"collection": "missing", "q": "*"})


async def test_refused_query_sends_nothing(conn, fake):
    before = len(fake.requests)
    with pytest.raises(ReadOnlyViolationError):
        await conn.execute({"collection": "products", "q": "*", "conversation": True})
    assert len(fake.requests) == before


async def test_embed_text_is_a_harness_bug(conn):
    with pytest.raises(ValueError, match="embed_text"):
        await conn.execute({"collection": "products", "embed_text": "tent"})


async def test_vector_search(conn, fake):
    vec = embed("ultralight tent")
    resp = await conn.vector_search("products", vec, top_k=4,
                                    filter={"in_stock": True, "price": {"$lt": 400}})
    s = fake.requests[-1][2]["searches"][0]
    assert s["vector_query"].startswith("embedding:([") and s["vector_query"].endswith("k:4)")
    assert s["filter_by"] == "in_stock:=true && price:<400"
    assert s["exclude_fields"] == "embedding" and s["per_page"] == 4
    assert resp.rows[0]["score_kind"] == "distance"
    assert resp.rows[0]["_score"] <= resp.rows[1]["_score"]
    with pytest.raises(ValueError):
        await conn.vector_search("products", ["a"])
    with pytest.raises(ValueError):
        await conn.vector_search("products", vec, filter={"a": {"$exists": True}})


async def test_analyze_column(conn):
    env = await conn.analyze_column("products", "brand", top_n=2, schema=None)
    assert env["row_count"] == len(PRODUCTS) and env["distinct_count"] == 6
    assert env["null_count"] == 0 and len(env["top_values"]) == 2
    num = await conn.analyze_column("products", "price")
    assert num["min"] == 39.0 and num["inferred_type"] == "numeric" and num["mean"]
    arr = await conn.analyze_column("products", "tags")
    assert arr["null_count"] is None and "array" in arr["null_count_skipped_reason"]
    nul = await conn.analyze_column("articles", "product_id")
    assert nul["null_count"] == sum(1 for a in ARTICLES if a["product_id"] is None)
    with pytest.raises(ValueError, match="not a facet"):
        await conn.analyze_column("products", "name")
    with pytest.raises(ValueError):
        await conn.analyze_column("products", "nope")


async def test_metadata(conn):
    assert await conn.get_version() == "Typesense 28.0"
    stats = await conn.get_database_stats()
    assert stats.table_count == 2 and stats.extra["documents"] == len(PRODUCTS) + len(ARTICLES)
    assert await conn.count_rows("products") == len(PRODUCTS)
    assert (await conn.sample("products", 2)).row_count == 2
    assert (await conn.get_table_stats("products")).row_count == len(PRODUCTS)


async def test_every_request_was_a_read(conn, fake):
    await conn.list_tables()
    await conn.describe_table("products")
    await conn.execute({"collection": "products", "q": "*", "facet_by": "brand"})
    await conn.analyze_column("products", "price")
    await conn.vector_search("products", embed("boot"))
    for method, path, _ in fake.requests:
        check_endpoint(method, path)
