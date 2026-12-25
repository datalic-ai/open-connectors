"""Live tests against a real Meilisearch, seeded with the sample catalog.

Skipped unless MEILISEARCH_INTEGRATION_URL is set (see
examples/docker-compose.yml). Seeds two indexes with the master key, then
connects through a read-only key created the way the README describes and
exercises the connector end to end — including that the key itself cannot
write.
"""

from __future__ import annotations

import asyncio
import os

import httpx
import pytest
from datalic_db_core.read_only import ReadOnlyViolationError

from datalic_meilisearch import MeilisearchConnector
from tests.sample_data import ARTICLES, DIM, PRODUCTS, article_text, embed, product_text

URL = os.environ.get("MEILISEARCH_INTEGRATION_URL")
MASTER = os.environ.get("MEILISEARCH_MASTER_KEY", "datalic-it-master-key")

pytestmark = pytest.mark.skipif(
    not URL, reason="MEILISEARCH_INTEGRATION_URL not set (start examples/docker-compose.yml)"
)

READ_ACTIONS = ["search", "documents.get", "indexes.get", "settings.get", "stats.get", "version"]


async def _wait(client: httpx.AsyncClient, task: dict, *, may_fail: bool = False) -> None:
    uid = task["taskUid"]
    for _ in range(300):
        t = (await client.get(f"/tasks/{uid}")).json()
        if t["status"] == "succeeded":
            return
        if t["status"] == "failed":
            if may_fail:
                return
            raise RuntimeError(t)
        await asyncio.sleep(0.1)
    raise TimeoutError(uid)


async def _seed() -> str:
    async with httpx.AsyncClient(base_url=URL, headers={"Authorization": f"Bearer {MASTER}"},
                                 timeout=60) as c:
        for uid in ("products", "articles"):
            r = await c.delete(f"/indexes/{uid}")
            if r.status_code == 202:
                await _wait(c, r.json(), may_fail=True)  # first run: index absent
            await _wait(c, (await c.post("/indexes", json={"uid": uid, "primaryKey": "id"})).json())
        settings = {
            "products": {"filterableAttributes": ["brand", "category", "in_stock", "price",
                                                  "rating", "tags"],
                         "sortableAttributes": ["price", "rating"]},
            "articles": {"filterableAttributes": ["topic", "product_id", "views"],
                         "sortableAttributes": ["views"]},
        }
        for uid, s in settings.items():
            s["embedders"] = {"default": {"source": "userProvided", "dimensions": DIM}}
            await _wait(c, (await c.patch(f"/indexes/{uid}/settings", json=s)).json())
        products = [{**p, "_vectors": {"default": embed(product_text(p))}} for p in PRODUCTS]
        articles = [{**a, "_vectors": {"default": embed(article_text(a))}} for a in ARTICLES]
        await _wait(c, (await c.post("/indexes/products/documents", json=products)).json())
        await _wait(c, (await c.post("/indexes/articles/documents", json=articles)).json())
        key = (await c.post("/keys", json={
            "name": "datalic-it-read", "actions": READ_ACTIONS,
            "indexes": ["products", "articles"], "expiresAt": None,
        })).json()
        return key["key"]


@pytest.fixture(scope="module")
def read_key():
    return asyncio.new_event_loop().run_until_complete(_seed())


@pytest.fixture
async def conn(read_key):
    c = MeilisearchConnector({"url": URL, "api_key": read_key})
    await c.connect()
    yield c
    await c.disconnect()


async def test_read_key_cannot_write(read_key):
    async with httpx.AsyncClient(base_url=URL,
                                 headers={"Authorization": f"Bearer {read_key}"}) as c:
        r = await c.post("/indexes/products/documents", json=[{"id": "x"}])
        assert r.status_code == 403


async def test_catalog(conn):
    assert await conn.test_connection()
    names = [t["name"] for t in await conn.list_tables()]
    assert {"products", "articles"} <= set(names)
    schema = await conn.describe_table("products")
    cols = {c.name: c for c in schema.columns}
    assert cols["id"].primary_key and schema.row_count == len(PRODUCTS)
    assert cols["price"].data_type == "float"
    assert "_vectors.default" in cols
    assert (await conn.get_version()).startswith("Meilisearch 1.")


async def test_keyword_search_with_filter(conn):
    resp = await conn.execute({"index": "products", "q": "waterproof",
                               "filter": 'category = "footwear"', "limit": 5})
    assert [r["id"] for r in resp.rows] == ["p08"]


async def test_facet_counts_are_rows(conn):
    resp = await conn.execute({"index": "products", "q": "", "limit": 0,
                               "facets": ["category", "price"]})
    cats = {r["value"]: r["count"] for r in resp.rows if r["facet"] == "category"}
    assert cats["tents"] == 3 and sum(cats.values()) == len(PRODUCTS)
    price = next(r for r in resp.rows if r["facet"] == "price" and "min" in r)
    assert price["min"] == 39.0 and price["max"] == 529.0


async def test_vector_search_with_filter(conn):
    resp = await conn.vector_search("products", embed("ultralight backpacking tent"), top_k=3)
    assert resp.rows[0]["id"] == "p01"
    assert resp.rows[0]["score_kind"] == "similarity"
    filtered = await conn.vector_search(
        "articles", embed("my stove will not light"), top_k=2,
        filter={"topic": "troubleshooting"},
    )
    assert filtered.rows[0]["id"] == "a08"
    assert all(r["topic"] == "troubleshooting" for r in filtered.rows)


async def test_analyze_column(conn):
    env = await conn.analyze_column("products", "brand", top_n=2)
    assert env["row_count"] == len(PRODUCTS) and env["null_count"] == 0
    assert env["distinct_count"] == 6 and len(env["top_values"]) == 2
    num = await conn.analyze_column("products", "price", where_clause="in_stock = true")
    assert num["row_count"] == 21 and num["max"] == 529.0


async def test_writes_are_refused_by_the_connector(conn):
    with pytest.raises(ReadOnlyViolationError):
        await conn.execute({"op": "delete_index", "index": "products"})
