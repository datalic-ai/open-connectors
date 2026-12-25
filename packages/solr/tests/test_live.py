"""Live tests against a real Solr node, seeded with the sample catalog.

Skipped unless SOLR_INTEGRATION_URL is set (see examples/docker-compose.yml).
Seeding uses raw HTTP (schema API + /update) — the connector itself is
read-only and is then exercised end to end, including its refusals.
"""

from __future__ import annotations

import asyncio
import os

import httpx
import pytest
from datalic_db_core.read_only import ReadOnlyViolationError

from datalic_solr import SolrConnector
from tests.sample_data import ARTICLES, DIM, PRODUCTS, article_text, embed, product_text

URL = os.environ.get("SOLR_INTEGRATION_URL")

pytestmark = pytest.mark.skipif(
    not URL, reason="SOLR_INTEGRATION_URL not set (start examples/docker-compose.yml)"
)

FIELDS = {
    "products": [("name", "text_general", False), ("description", "text_general", False),
                 ("brand", "string", False), ("category", "string", False),
                 ("price", "pdouble", False), ("rating", "pdouble", False),
                 ("in_stock", "boolean", False), ("stock_qty", "pint", False),
                 ("tags", "string", True), ("created_at", "pdate", False)],
    "articles": [("title", "text_general", False), ("body", "text_general", False),
                 ("topic", "string", False), ("product_id", "string", False),
                 ("views", "pint", False), ("published_at", "pdate", False)],
}


async def _seed() -> None:
    async with httpx.AsyncClient(base_url=URL, timeout=60) as c:
        for _ in range(90):
            try:
                if (await c.get("/solr/products/admin/ping")).status_code == 200:
                    break
            except httpx.HTTPError:
                pass
            await asyncio.sleep(1)
        for core, docs, text in (("products", PRODUCTS, product_text),
                                 ("articles", ARTICLES, article_text)):
            schema = await c.get(f"/solr/{core}/schema/fields")
            existing = {f["name"] for f in schema.json()["fields"]}
            types = {t["name"] for t in (await c.get(f"/solr/{core}/schema/fieldtypes")).json()["fieldTypes"]}
            cmds: dict = {}
            if "knn_vector_64" not in types:
                cmds["add-field-type"] = {"name": "knn_vector_64", "class": "solr.DenseVectorField",
                                          "vectorDimension": DIM, "similarityFunction": "cosine"}
            adds = [{"name": n, "type": t, "multiValued": mv, "stored": True}
                    for n, t, mv in FIELDS[core] if n not in existing]
            if "embedding" not in existing:
                adds.append({"name": "embedding", "type": "knn_vector_64", "stored": True})
            if adds:
                cmds["add-field"] = adds
            if cmds:
                r = await c.post(f"/solr/{core}/schema", json=cmds)
                assert r.status_code == 200, r.text
            await c.post(f"/solr/{core}/update", params={"commit": "true"},
                         json={"delete": {"query": "*:*"}})
            payload = []
            for d in docs:
                doc = {k: v for k, v in d.items() if v is not None}
                for date_key in ("created_at", "published_at"):
                    if date_key in doc:
                        doc[date_key] = f"{doc[date_key]}T00:00:00Z"
                doc["embedding"] = embed(text(d))
                payload.append(doc)
            r = await c.post(f"/solr/{core}/update", params={"commit": "true"}, json=payload)
            assert r.status_code == 200, r.text


@pytest.fixture(scope="module", autouse=True)
def seeded():
    asyncio.new_event_loop().run_until_complete(_seed())


@pytest.fixture
async def conn():
    c = SolrConnector({"url": URL})
    await c.connect()
    yield c
    await c.disconnect()


async def test_catalog(conn):
    assert await conn.test_connection()
    assert {"products", "articles"} <= {t["name"] for t in await conn.list_tables()}
    schema = await conn.describe_table("products")
    cols = {c.name: c for c in schema.columns}
    assert schema.row_count == len(PRODUCTS)
    assert cols["price"].data_type == "float" and cols["tags"].data_type == "array"
    assert cols["embedding"].native_type == "vector(64, cosine)"
    assert (await conn.get_version()).startswith("Solr 9")


async def test_keyword_search_with_filter(conn):
    resp = await conn.execute({"collection": "products", "query": "description:waterproof",
                               "filter": ["category:footwear"], "fields": "id,name"})
    assert [r["id"] for r in resp.rows] == ["p08"]


async def test_json_facets_become_rows(conn):
    resp = await conn.execute({"collection": "products", "query": "*:*", "limit": 0, "facet": {
        "by_cat": {"type": "terms", "field": "category", "limit": 20,
                   "facet": {"total": "sum(price)", "brands": "unique(brand)"}}}})
    by_cat = {r["by_cat"]: r for r in resp.rows}
    assert by_cat["tents"]["count"] == 3 and by_cat["tents"]["total"] == 997.0
    assert sum(r["count"] for r in resp.rows) == len(PRODUCTS)
    nested = await conn.execute({"collection": "products", "limit": 0, "facet": {
        "cat": {"type": "terms", "field": "category", "facet": {
            "brand": {"type": "terms", "field": "brand"}}}}})
    assert {"cat", "cat.count", "brand", "count"} <= set(nested.columns)


async def test_vector_search_with_filter(conn):
    resp = await conn.vector_search("products", embed("ultralight backpacking tent"), top_k=3)
    assert resp.rows[0]["id"] == "p01" and resp.rows[0]["score_kind"] == "similarity"
    assert "embedding" not in resp.rows[0]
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
    num = await conn.analyze_column("products", "price", where_clause="in_stock:true")
    assert num["row_count"] == 21 and num["max"] == 529.0 and num["mean"]


async def test_refusals(conn):
    with pytest.raises(ReadOnlyViolationError):
        await conn.execute({"collection": "products", "params": {"qt": "/update",
                                                                 "stream.body": "<delete/>"}})
    with pytest.raises(ReadOnlyViolationError):
        await conn.execute({"collection": "products", "query": "{!xmlparser}<a/>"})
    assert await conn.count_rows("products") == len(PRODUCTS)
