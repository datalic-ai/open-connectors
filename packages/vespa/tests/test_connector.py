"""Connector behaviour against an in-memory fake (Vespa runs unit-only here)."""

from __future__ import annotations

import inspect

import pytest
from datalic_db_core.read_only import ReadOnlyViolationError

from datalic_db_core import ANALYZE_COLUMN_PARAMS, DatabaseConnector, SupportsVectorSearch
from datalic_vespa import VespaConnector
from datalic_vespa.connector import VespaError, parse_schema_fields
from datalic_vespa.read_guard import check_endpoint
from tests.fake_server import PRODUCT_SD, FakeVespa
from tests.sample_data import ARTICLES, PRODUCTS, embed


@pytest.fixture
def fake():
    return FakeVespa()


@pytest.fixture
async def conn(fake):
    c = VespaConnector({"url": "http://vespa.test:8080", "config_url": "http://cfg:19071",
                        "token": "t"}, transport=fake.transport())
    await c.connect()
    yield c
    await c.disconnect()


def test_protocols():
    c = VespaConnector({})
    assert isinstance(c, DatabaseConnector) and isinstance(c, SupportsVectorSearch)
    params = inspect.signature(VespaConnector.analyze_column).parameters
    assert all(p in params for p in ANALYZE_COLUMN_PARAMS)


def test_parse_schema_fields():
    fields = {f["name"]: f for f in parse_schema_fields(PRODUCT_SD)}
    assert fields["price"]["type"] == "double"
    assert fields["embedding"]["type"] == "tensor<float>(x[64])"
    assert fields["brand"]["indexing"] == ["summary", "attribute"]


async def test_list_tables(conn, fake):
    assert [t["name"] for t in await conn.list_tables()] == ["article", "product"]
    c = VespaConnector({"schemas": ["product", {"name": "article"}]}, transport=fake.transport())
    assert [t["name"] for t in await c.list_tables()] == ["article", "product"]
    with pytest.raises(ValueError, match="schemas"):
        await VespaConnector({}, transport=fake.transport()).list_tables()


async def test_describe_table_from_schema_file(conn):
    schema = await conn.describe_table("product")
    cols = {c.name: c for c in schema.columns}
    assert cols["documentid"].primary_key
    assert cols["price"].data_type == "float" and "attribute" in cols["price"].description
    assert cols["tags"].data_type == "array"
    assert cols["embedding"].native_type.startswith("vector(64")
    assert schema.row_count == len(PRODUCTS)


async def test_describe_table_by_sampling(fake):
    c = VespaConnector({"schemas": ["article"]}, transport=fake.transport())
    schema = await c.describe_table("article")
    cols = {c.name: c for c in schema.columns}
    assert cols["views"].data_type == "integer" and cols["title"].data_type == "string"


async def test_execute(conn, fake):
    resp = await conn.execute({"yql": "select * from product where true"}, max_rows=3)
    assert fake.requests[-1][2] == {"yql": "select * from product where true", "hits": 3}
    assert resp.row_count == 3 and resp.truncated and resp.total_row_count == len(PRODUCTS)
    assert resp.columns[0] == "documentid" and "sddocname" not in resp.columns
    await conn.execute({"yql": "select * from product where true limit 5"}, offset=5)
    assert fake.requests[-1][2] == {"yql": "select * from product where true limit 5",
                                    "offset": 5}
    with pytest.raises(ValueError, match="order by"):
        await conn.execute({"yql": "select * from product where true"}, order_by="price")


async def test_grouping_becomes_rows(conn, fake):
    fake.next_result = {"root": {"fields": {"totalCount": 24}, "children": [
        {"id": "group:root:0", "children": [{"id": "grouplist:category", "label": "category",
                                             "children": [{"id": "group:string:tents",
                                                           "value": "tents",
                                                           "fields": {"count()": 3}}]}]}]}}
    resp = await conn.execute({"yql": "select * from product where true limit 0 | "
                                      "all(group(category) each(output(count())))"})
    assert resp.rows == [{"category": "tents", "count": 3}] and resp.truncated is False


async def test_result_errors_raise(conn):
    with pytest.raises(VespaError):
        await conn.execute({"yql": "select * from nothing where true"})


async def test_refused_query_sends_nothing(conn, fake):
    before = len(fake.requests)
    with pytest.raises(ReadOnlyViolationError):
        await conn.execute({"yql": "select * from product where true", "searchChain": "w"})
    with pytest.raises(ValueError, match="embed_text"):
        await conn.execute({"yql": "select * from product where true", "embed_text": "x"})
    assert len(fake.requests) == before


async def test_vector_search(conn, fake):
    vec = embed("ultralight tent")
    resp = await conn.vector_search("product", vec, top_k=3,
                                    filter={"in_stock": True, "price": {"$lt": 400}})
    body = fake.requests[-1][2]
    assert body["yql"] == ("select * from product where {targetHits:3}nearestNeighbor(embedding, q)"
                           " and (in_stock = true and price < 400)")
    assert body["input.query(q)"] == vec and body["ranking"] == "semantic" and body["hits"] == 3
    row = resp.rows[0]
    assert row["score_kind"] == "similarity" and row["_score"] == 0.9 and "embedding" not in row
    with pytest.raises(ValueError):
        await conn.vector_search("product", [True])
    with pytest.raises(ValueError):
        await conn.vector_search("product; x", vec)


async def test_analyze_column(conn, fake):
    fake.next_result = {"root": {"fields": {"totalCount": 24}, "children": [
        {"id": "group:root:0", "fields": {"count()": 24, "min(price)": 39.0, "max(price)": 529.0,
                                          "avg(price)": 190.0, "stddev(price)": 140.0},
         "children": [{"id": "grouplist:price", "label": "price", "fields": {"count()": 22},
                       "children": [{"id": "group:double:39.0", "value": "39.0",
                                     "fields": {"count()": 2}}]}]}]}}
    env = await conn.analyze_column("product", "price", top_n=5, where_clause="in_stock = true")
    yql = fake.requests[-1][2]["yql"]
    assert "where in_stock = true limit 0" in yql and "max(5)" in yql and "stddev(price)" in yql
    assert env["row_count"] == 24 and env["distinct_count"] == 22
    assert env["min"] == 39.0 and env["mean"] == 190.0 and env["null_count"] is None
    assert env["top_values"] == [{"value": "39.0", "count": 2}]
    with pytest.raises(ValueError):
        await conn.analyze_column("product", "price", where_clause="true | all(x)")


async def test_metadata(conn):
    assert await conn.get_version() == "Vespa 8.400.1"
    assert await conn.test_connection()
    stats = await conn.get_database_stats()
    assert stats.table_count == 2 and stats.extra["documents"] == len(PRODUCTS) + len(ARTICLES)


async def test_every_request_was_a_read(conn, fake):
    await conn.list_tables()
    await conn.describe_table("product")
    await conn.execute({"yql": "select * from product where true"})
    await conn.vector_search("product", embed("boot"))
    for method, path, _ in fake.requests:
        check_endpoint(method, path)
