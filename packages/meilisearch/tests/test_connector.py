"""Connector behaviour against an in-memory fake server."""

from __future__ import annotations

import pytest
from datalic_db_core.read_only import ReadOnlyViolationError

from datalic_db_core import ANALYZE_COLUMN_PARAMS, DatabaseConnector, SupportsVectorSearch
from datalic_meilisearch import MeilisearchConnector
from datalic_meilisearch.read_guard import check_endpoint
from tests.fake_server import FakeMeili
from tests.sample_data import PRODUCTS, embed


@pytest.fixture
def fake():
    return FakeMeili()


@pytest.fixture
async def conn(fake):
    c = MeilisearchConnector({"url": "http://meili.test", "api_key": "k"},
                             transport=fake.transport())
    await c.connect()
    yield c
    await c.disconnect()


def test_satisfies_protocols():
    c = MeilisearchConnector({})
    assert isinstance(c, DatabaseConnector)
    assert isinstance(c, SupportsVectorSearch)


def test_analyze_column_accepts_every_protocol_keyword():
    import inspect
    params = inspect.signature(MeilisearchConnector.analyze_column).parameters
    for name in ANALYZE_COLUMN_PARAMS:
        assert name in params


async def test_list_tables(conn):
    tables = await conn.list_tables()
    assert [t["name"] for t in tables] == ["articles", "products"]
    assert tables[0]["schema"] is None


async def test_list_tables_falls_back_to_configured_indexes_for_a_search_key(fake):
    import httpx

    def handler(request):
        if request.url.path == "/indexes":
            return httpx.Response(403, json={"message": "forbidden", "code": "invalid_api_key"})
        return fake.handle(request)

    c = MeilisearchConnector({"url": "http://m", "indexes": ["products"]},
                             transport=httpx.MockTransport(handler))
    assert [t["name"] for t in await c.list_tables()] == ["products"]


async def test_describe_table(conn):
    schema = await conn.describe_table("products")
    names = [c.name for c in schema.columns]
    assert names[0] == "id" and schema.columns[0].primary_key
    price = next(c for c in schema.columns if c.name == "price")
    assert price.data_type == "float"
    assert "filterable" in price.description and "sortable" in price.description
    vec = next(c for c in schema.columns if c.name == "_vectors.default")
    assert vec.data_type == "array" and "64" in vec.native_type
    assert schema.row_count == len(PRODUCTS)


async def test_search_returns_hits_and_marks_truncation(conn):
    resp = await conn.execute({"index": "products", "q": "", "limit": 3})
    assert resp.row_count == 3 and resp.truncated
    assert resp.total_row_count == len(PRODUCTS)
    assert "name" in resp.columns


async def test_facets_flatten_into_rows(conn):
    resp = await conn.execute({"index": "products", "q": "", "limit": 0,
                               "facets": ["brand", "price"]})
    brand_rows = [r for r in resp.rows if r["facet"] == "brand"]
    assert sum(r["count"] for r in brand_rows) == len(PRODUCTS)
    price = [r for r in resp.rows if r["facet"] == "price"][-1]
    assert price["min"] == 39.0 and price["max"] == 529.0
    assert resp.truncated is False


async def test_order_by_and_offset_are_applied(conn, fake):
    await conn.execute({"index": "products", "q": ""}, order_by="price",
                       order_dir="desc", offset=4, max_rows=2)
    _, path, body = fake.requests[-1]
    assert path == "/indexes/products/search"
    assert body == {"q": "", "limit": 2, "sort": ["price:desc"], "offset": 4}


async def test_bad_sort_direction_raises(conn):
    with pytest.raises(ValueError):
        await conn.execute({"index": "products", "q": ""}, order_by="price", order_dir="up")


async def test_documents_and_facet_search_ops(conn, fake):
    resp = await conn.execute({"op": "documents", "index": "articles", "limit": 2})
    assert resp.row_count == 2 and resp.truncated
    fake.next_response = {"facetHits": [{"value": "Ridgeline", "count": 5}]}
    resp = await conn.execute({"op": "facet_search", "index": "products",
                               "facetName": "brand", "facetQuery": "rid"})
    assert resp.rows == [{"facet": "brand", "value": "Ridgeline", "count": 5}]


async def test_write_query_is_refused_before_any_request(conn, fake):
    before = len(fake.requests)
    with pytest.raises(ReadOnlyViolationError):
        await conn.execute({"op": "delete_index", "index": "products"})
    assert len(fake.requests) == before


async def test_embed_text_is_a_harness_bug(conn):
    with pytest.raises(ValueError, match="embed_text"):
        await conn.execute({"index": "products", "embed_text": "tent"})


async def test_vector_search_sends_hybrid_with_filter_and_labels_scores(conn, fake):
    vec = embed("ultralight tent")
    resp = await conn.vector_search("products", vec, top_k=3,
                                    filter={"in_stock": True, "price": {"$lt": 400}})
    _, path, body = fake.requests[-1]
    assert path == "/indexes/products/search"
    assert body["vector"] == vec and body["limit"] == 3
    assert body["hybrid"] == {"embedder": "default", "semanticRatio": 1.0}
    assert body["filter"] == "in_stock = true AND price < 400"
    assert resp.rows[0]["score_kind"] == "similarity"
    assert "_score" in resp.rows[0] and "_vectors" not in resp.rows[0]


async def test_vector_search_rejects_bad_vectors(conn):
    with pytest.raises(ValueError):
        await conn.vector_search("products", [True, 0.1])
    with pytest.raises(ValueError):
        await conn.vector_search("products", [])


async def test_analyze_column(conn):
    env = await conn.analyze_column("products", "brand", top_n=3, schema="ignored")
    assert env["row_count"] == len(PRODUCTS)
    assert env["distinct_count"] == 6
    assert env["top_values"][0]["count"] >= env["top_values"][1]["count"]
    assert len(env["top_values"]) == 3
    num = await conn.analyze_column("products", "price")
    assert num["min"] == 39.0 and num["inferred_type"] == "numeric"


async def test_analyze_column_refuses_non_filterable_field(conn):
    with pytest.raises(ValueError, match="not filterable"):
        await conn.analyze_column("products", "description")


async def test_metadata(conn):
    assert await conn.get_version() == "Meilisearch 1.12.0"
    stats = await conn.get_database_stats()
    assert stats.table_count == 2 and stats.extra["documents"] == len(PRODUCTS) + 12
    assert await conn.count_rows("products") == len(PRODUCTS)
    assert (await conn.sample("products", 2)).row_count == 2


async def test_every_request_the_connector_made_was_a_read(conn, fake):
    await conn.list_tables()
    await conn.describe_table("products")
    await conn.execute({"index": "products", "q": "", "facets": ["brand"]})
    await conn.analyze_column("products", "price")
    await conn.vector_search("products", embed("boot"))
    for method, path, _ in fake.requests:
        check_endpoint(method, path)
