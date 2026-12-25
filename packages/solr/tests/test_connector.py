"""Connector behaviour against an in-memory fake server."""

from __future__ import annotations

import inspect

import pytest
from datalic_db_core.read_only import ReadOnlyViolationError

from datalic_db_core import ANALYZE_COLUMN_PARAMS, DatabaseConnector, SupportsVectorSearch
from datalic_solr import SolrConnector
from datalic_solr.read_guard import check_endpoint
from tests.fake_server import FakeSolr
from tests.sample_data import ARTICLES, PRODUCTS, embed


@pytest.fixture
def fake():
    return FakeSolr()


@pytest.fixture
async def conn(fake):
    c = SolrConnector({"url": "http://solr.test:8983/solr", "username": "reader",
                       "password": "pw"}, transport=fake.transport())
    await c.connect()
    yield c
    await c.disconnect()


def test_protocols():
    c = SolrConnector({})
    assert isinstance(c, DatabaseConnector) and isinstance(c, SupportsVectorSearch)
    params = inspect.signature(SolrConnector.analyze_column).parameters
    assert all(p in params for p in ANALYZE_COLUMN_PARAMS)
    assert c._base_url() == "http://localhost:8983"
    assert SolrConnector({"url": "http://h:1/solr/"})._base_url() == "http://h:1"


async def test_list_tables_cloud_and_standalone(conn):
    assert [t["name"] for t in await conn.list_tables()] == ["articles", "products"]
    standalone = FakeSolr(cloud=False)
    c = SolrConnector({"url": "http://s"}, transport=standalone.transport())
    assert [t["name"] for t in await c.list_tables()] == ["articles", "products"]
    assert standalone.requests[-1][2] == {"action": "STATUS"}


async def test_describe_table(conn):
    schema = await conn.describe_table("products")
    cols = {c.name: c for c in schema.columns}
    assert schema.columns[0].name == "id" and cols["id"].primary_key
    assert "_version_" not in cols
    assert cols["price"].data_type == "float"
    assert cols["stock_qty"].data_type == "integer"
    assert cols["created_at"].data_type == "datetime"
    assert cols["tags"].data_type == "array"
    assert cols["embedding"].native_type == "vector(64, cosine)"
    assert "tokenized" in cols["name"].description
    assert schema.row_count == len(PRODUCTS)


async def test_execute_posts_json_request(conn, fake):
    resp = await conn.execute({"collection": "products", "query": "name:tent"}, max_rows=3)
    method, path, _, body = fake.requests[-1]
    assert (method, path) == ("POST", "/solr/products/select")
    assert body == {"query": "name:tent", "limit": 3}
    assert resp.row_count == 3 and resp.truncated and resp.total_row_count == len(PRODUCTS)
    assert "_version_" not in resp.columns


async def test_order_offset_defaults(conn, fake):
    await conn.execute({"collection": "products"}, order_by="price", order_dir="desc",
                       offset=4, max_rows=2)
    assert fake.requests[-1][3] == {"query": "*:*", "limit": 2, "sort": "price desc",
                                    "offset": 4}
    with pytest.raises(ValueError):
        await conn.execute({"collection": "products"}, order_by="price; x")
    with pytest.raises(ValueError):
        await conn.execute({"collection": "products"}, order_by="price", order_dir="sideways")


async def test_json_facets_become_rows(conn, fake):
    fake.next_select = {"response": {"numFound": 24, "start": 0, "docs": []},
                        "facets": {"count": 24, "by_cat": {"buckets": [
                            {"val": "tents", "count": 3, "total": 997.0}]}}}
    resp = await conn.execute({"collection": "products", "limit": 0, "facet": {
        "by_cat": {"type": "terms", "field": "category", "facet": {"total": "sum(price)"}}}})
    assert resp.rows == [{"by_cat": "tents", "count": 3, "total": 997.0}]
    assert resp.truncated is False


async def test_refused_request_sends_nothing(conn, fake):
    before = len(fake.requests)
    with pytest.raises(ReadOnlyViolationError):
        await conn.execute({"collection": "products", "params": {"qt": "/update"}})
    assert len(fake.requests) == before


async def test_embed_text_is_a_harness_bug(conn):
    with pytest.raises(ValueError, match="embed_text"):
        await conn.execute({"collection": "products", "embed_text": "tent"})


async def test_vector_search(conn, fake):
    vec = embed("ultralight tent")
    resp = await conn.vector_search("products", vec, top_k=3,
                                    filter={"in_stock": True, "price": {"$lt": 400}})
    body = fake.requests[-1][3]
    assert body["query"].startswith("{!knn f=embedding topK=3}[")
    assert body["filter"] == ["in_stock:true", "price:[* TO 400}"]
    assert body["fields"] == "*,score"
    row = resp.rows[0]
    assert row["score_kind"] == "similarity" and "_score" in row and "embedding" not in row
    with pytest.raises(ValueError):
        await conn.vector_search("products", [])


async def test_analyze_column(conn, fake):
    fake.next_select = {"response": {"numFound": 24, "docs": []}, "facets": {
        "count": 24, "distinct": 6, "missing": {"count": 0},
        "top": {"buckets": [{"val": "Aerowild", "count": 5}, {"val": "Northpeak", "count": 5}]}}}
    env = await conn.analyze_column("products", "brand", top_n=2, schema="x")
    body = fake.requests[-1][3]
    assert body["facet"]["distinct"] == "unique(brand)"
    assert body["facet"]["top"] == {"type": "terms", "field": "brand", "limit": 2}
    assert env["row_count"] == 24 and env["distinct_count"] == 6 and env["null_count"] == 0
    assert env["top_values"][0] == {"value": "Aerowild", "count": 5}

    fake.next_select = {"response": {"numFound": 21}, "facets": {
        "count": 21, "distinct": 20, "missing": {"count": 0}, "min": 39.0, "max": 529.0,
        "mean": 190.1, "stddev": 140.2, "top": {"buckets": []}}}
    num = await conn.analyze_column("products", "price", where_clause="in_stock:true")
    assert fake.requests[-1][3]["filter"] == ["in_stock:true"]
    assert num["max"] == 529.0 and num["inferred_type"] == "numeric" and num["stddev"]

    fake.next_select = {"response": {"numFound": 24}, "facets": {"count": 24, "distinct": 90,
                                                                  "missing": {"count": 0}}}
    text = await conn.analyze_column("products", "name")
    assert "top" not in fake.requests[-1][3]["facet"] and "tokenized" in text["top_values_skipped_reason"]
    with pytest.raises(ReadOnlyViolationError):
        await conn.analyze_column("products", "price", where_clause="{!xmlparser}<a/>")
    with pytest.raises(ValueError):
        await conn.analyze_column("products", "embedding")


async def test_metadata(conn):
    assert await conn.get_version() == "Solr 9.7.0"
    stats = await conn.get_database_stats()
    assert stats.table_count == 2 and stats.extra["documents"] == len(PRODUCTS) + len(ARTICLES)
    assert (await conn.sample("articles", 2)).row_count == 2


async def test_every_request_was_a_read(conn, fake):
    await conn.list_tables()
    await conn.describe_table("products")
    await conn.execute({"collection": "products", "query": "*:*"})
    await conn.vector_search("products", embed("boot"))
    for method, path, params, _ in fake.requests:
        check_endpoint(method, path, params)
