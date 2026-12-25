"""Live tests against a real Typesense, seeded with the sample catalog.

Skipped unless TYPESENSE_INTEGRATION_URL is set (see
examples/docker-compose.yml). Seeds two collections with the admin key, then
connects with the read-only keys the README describes: a key limited to
``documents:search`` + ``collections:get`` + ``collections:list`` for catalog reads, and a scoped
search key derived from a search-only parent key — and proves neither can
write.
"""

from __future__ import annotations

import asyncio
import base64
import hashlib
import hmac
import json
import os

import httpx
import pytest
from datalic_db_core.read_only import ReadOnlyViolationError

from datalic_typesense import TypesenseConnector
from tests.fake_server import SCHEMAS
from tests.sample_data import ARTICLES, PRODUCTS, article_text, embed, product_text

URL = os.environ.get("TYPESENSE_INTEGRATION_URL")
ADMIN = os.environ.get("TYPESENSE_ADMIN_KEY", "datalic-it-admin-key")

pytestmark = pytest.mark.skipif(
    not URL, reason="TYPESENSE_INTEGRATION_URL not set (start examples/docker-compose.yml)"
)


def scoped_search_key(parent: str, embedded: dict) -> str:
    """Typesense scoped key: base64(base64(hmac(parent, params)) + parent[:4] + params)."""
    params = json.dumps(embedded)
    digest = base64.b64encode(
        hmac.new(parent.encode(), params.encode(), hashlib.sha256).digest()
    ).decode()
    return base64.b64encode(f"{digest}{parent[:4]}{params}".encode()).decode()


async def _seed() -> tuple[str, str]:
    async with httpx.AsyncClient(base_url=URL, headers={"X-TYPESENSE-API-KEY": ADMIN},
                                 timeout=60) as c:
        for _ in range(60):
            try:
                if (await c.get("/health")).json().get("ok"):
                    break
            except httpx.HTTPError:
                pass
            await asyncio.sleep(1)
        for name, docs, text in (("products", PRODUCTS, product_text),
                                 ("articles", ARTICLES, article_text)):
            await c.delete(f"/collections/{name}")
            r = await c.post("/collections", json={"name": name, "fields": SCHEMAS[name]})
            assert r.status_code == 201, r.text
            lines = "\n".join(
                json.dumps({k: v for k, v in {**d, "embedding": embed(text(d))}.items()
                            if v is not None})
                for d in docs
            )
            r = await c.post(f"/collections/{name}/documents/import", content=lines,
                             params={"action": "create"},
                             headers={"Content-Type": "text/plain"})
            assert all(json.loads(x)["success"] for x in r.text.splitlines()), r.text
        read = (await c.post("/keys", json={
            "description": "datalic read", "actions": ["documents:search", "collections:get", "collections:list"],
            "collections": ["products", "articles"]})).json()["value"]
        parent = (await c.post("/keys", json={
            "description": "datalic search parent", "actions": ["documents:search"],
            "collections": ["products", "articles"]})).json()["value"]
        return read, scoped_search_key(parent, {"exclude_fields": "embedding"})


@pytest.fixture(scope="module")
def keys():
    return asyncio.new_event_loop().run_until_complete(_seed())


@pytest.fixture
async def conn(keys):
    c = TypesenseConnector({"url": URL, "api_key": keys[0]})
    await c.connect()
    yield c
    await c.disconnect()


async def test_keys_cannot_write(keys):
    for key in keys:
        async with httpx.AsyncClient(base_url=URL, headers={"X-TYPESENSE-API-KEY": key}) as c:
            r = await c.post("/collections/products/documents", json={"id": "x", "name": "x"})
            assert r.status_code in (401, 403), r.text
            r = await c.delete("/collections/products")
            assert r.status_code in (401, 403), r.text


async def test_catalog(conn):
    assert await conn.test_connection()
    names = [t["name"] for t in await conn.list_tables()]
    assert {"products", "articles"} <= set(names)
    schema = await conn.describe_table("products")
    cols = {c.name: c for c in schema.columns}
    assert schema.row_count == len(PRODUCTS) and cols["embedding"].native_type == "vector(64, cosine)"


async def test_keyword_search_with_filter(conn):
    resp = await conn.execute({"collection": "products", "q": "waterproof",
                               "query_by": "name,description",
                               "filter_by": "category:=footwear"})
    assert [r["id"] for r in resp.rows] == ["p08"]


async def test_facets_and_groups(conn):
    resp = await conn.execute({"collection": "products", "q": "*", "per_page": 0,
                               "facet_by": "category,price"})
    cats = {r["value"]: r["count"] for r in resp.rows if r["facet"] == "category" and "value" in r}
    assert cats["tents"] == 3 and sum(cats.values()) == len(PRODUCTS)
    price = next(r for r in resp.rows if r["facet"] == "price" and "min" in r)
    assert price["min"] == 39.0 and price["max"] == 529.0
    grouped = await conn.execute({"collection": "products", "q": "*", "group_by": "category",
                                  "group_limit": 1, "per_page": 20})
    assert len({r["group.category"] for r in grouped.rows}) == 9


async def test_vector_search_with_filter(conn):
    resp = await conn.vector_search("products", embed("ultralight backpacking tent"), top_k=3)
    assert resp.rows[0]["id"] == "p01" and resp.rows[0]["score_kind"] == "distance"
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
    num = await conn.analyze_column("products", "price", where_clause="in_stock:=true")
    assert num["row_count"] == 21 and num["max"] == 529.0


async def test_scoped_search_key_searches(keys):
    c = TypesenseConnector({"url": URL, "api_key": keys[1],
                            "collections": ["products", "articles"], "vector_field": "embedding"})
    assert [t["name"] for t in await c.list_tables()] == ["articles", "products"]
    resp = await c.vector_search("products", embed("down sleeping bag for winter"), top_k=1)
    assert resp.rows[0]["id"] == "p04"
    assert await c.count_rows("articles") == len(ARTICLES)
    await c.disconnect()


async def test_connector_refuses_writes(conn):
    with pytest.raises(ReadOnlyViolationError):
        await conn.execute({"op": "import", "collection": "products"})
