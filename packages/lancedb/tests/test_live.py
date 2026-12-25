"""Live tests against a real local LanceDB dataset (embedded — no service).

Opt-in like every live suite: skipped unless LANCEDB_LIVE=1. Writes the
sample catalog (products + support articles, 64-d hashed bag-of-words
vectors, a full-text index on article bodies) to a temporary directory with
the real library, then runs the connector — which only reads — against it.
"""

from __future__ import annotations

import asyncio
import os

import pyarrow as pa
import pytest
from datalic_db_core.read_only import ReadOnlyViolationError

from datalic_lancedb import LanceDBConnector
from tests.sample_data import ARTICLES, DIM, PRODUCTS, article_text, embed, product_text

pytestmark = pytest.mark.skipif(os.environ.get("LANCEDB_LIVE") != "1",
                                reason="LANCEDB_LIVE=1 not set")


async def _seed(uri: str) -> None:
    import lancedb

    db = await lancedb.connect_async(uri)
    products = pa.Table.from_pylist(
        [{**p, "vector": embed(product_text(p))} for p in PRODUCTS],
        schema=pa.schema([
            ("id", pa.string()), ("name", pa.string()), ("brand", pa.string()),
            ("category", pa.string()), ("price", pa.float64()), ("rating", pa.float64()),
            ("in_stock", pa.bool_()), ("stock_qty", pa.int64()),
            ("tags", pa.list_(pa.string())), ("created_at", pa.string()),
            ("description", pa.string()), ("vector", pa.list_(pa.float32(), DIM)),
        ]))
    articles = pa.Table.from_pylist(
        [{**a, "vector": embed(article_text(a))} for a in ARTICLES],
        schema=pa.schema([
            ("id", pa.string()), ("title", pa.string()), ("topic", pa.string()),
            ("product_id", pa.string()), ("views", pa.int64()), ("published_at", pa.string()),
            ("body", pa.string()), ("vector", pa.list_(pa.float32(), DIM)),
        ]))
    await db.create_table("products", products, mode="overwrite")
    art = await db.create_table("articles", articles, mode="overwrite")
    from lancedb.index import FTS
    await art.create_index("body", config=FTS())


@pytest.fixture(scope="module")
def uri(tmp_path_factory):
    path = str(tmp_path_factory.mktemp("lancedb"))
    asyncio.new_event_loop().run_until_complete(_seed(path))
    return path


@pytest.fixture
async def conn(uri):
    c = LanceDBConnector({"uri": uri, "metric": "cosine"})
    await c.connect()
    yield c
    await c.disconnect()


async def test_catalog(conn):
    assert await conn.test_connection()
    assert [t["name"] for t in await conn.list_tables()] == ["articles", "products"]
    schema = await conn.describe_table("products")
    cols = {c.name: c for c in schema.columns}
    assert schema.row_count == len(PRODUCTS)
    assert cols["vector"].native_type.startswith(f"vector({DIM}")
    assert cols["tags"].data_type == "array"


async def test_scan_and_count(conn):
    resp = await conn.execute({"op": "scan", "table": "products",
                               "where": "category = 'footwear' AND price > 100",
                               "select": ["id", "price"]})
    assert sorted(r["id"] for r in resp.rows) == ["p07", "p08"]
    count = await conn.execute({"op": "count", "table": "products",
                                "where": "array_has(tags, 'ultralight')"})
    assert count.rows == [{"count": sum("ultralight" in p["tags"] for p in PRODUCTS)}]
    page = await conn.execute({"op": "scan", "table": "products"}, max_rows=5, offset=20)
    assert page.row_count == 4 and page.total_row_count == len(PRODUCTS)


async def test_full_text_search(conn):
    resp = await conn.execute({"op": "fts", "table": "articles", "text": "canister stove",
                               "limit": 3})
    assert resp.rows[0]["id"] == "a08"


async def test_vector_search_with_filter(conn):
    resp = await conn.vector_search("products", embed("ultralight backpacking tent"), top_k=3)
    assert resp.rows[0]["id"] == "p01" and resp.rows[0]["score_kind"] == "distance"
    assert resp.rows[0]["_score"] <= resp.rows[1]["_score"] and "vector" not in resp.rows[0]
    filtered = await conn.vector_search("articles", embed("my stove will not light"), top_k=2,
                                        filter={"topic": "troubleshooting"})
    assert filtered.rows[0]["id"] == "a08"
    assert all(r["topic"] == "troubleshooting" for r in filtered.rows)


async def test_analyze_column(conn):
    env = await conn.analyze_column("products", "brand", top_n=2)
    assert env["row_count"] == len(PRODUCTS) and env["distinct_count"] == 6
    assert env["null_count"] == 0 and len(env["top_values"]) == 2
    nul = await conn.analyze_column("articles", "product_id")
    assert nul["null_count"] == 1
    num = await conn.analyze_column("products", "price", where_clause="in_stock = TRUE")
    assert num["row_count"] == 21 and num["max"] == 529.0 and num["stddev"]


async def test_refusals_leave_data_untouched(conn):
    with pytest.raises(ReadOnlyViolationError):
        await conn.execute({"op": "delete", "table": "products", "where": "true"})
    with pytest.raises(ReadOnlyViolationError):
        await conn.execute({"op": "scan", "table": "products", "where": "1=1; DROP TABLE x"})
    assert await conn.count_rows("products") == len(PRODUCTS)
