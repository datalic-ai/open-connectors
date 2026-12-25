"""Connector behaviour against the in-memory fake (Algolia is cloud-only)."""

from __future__ import annotations

import inspect

import pytest
from datalic_db_core.read_only import ReadOnlyViolationError

from datalic_db_core import ANALYZE_COLUMN_PARAMS, DatabaseConnector, SupportsVectorSearch
from datalic_algolia import CAPABILITIES, AlgoliaConnector
from datalic_algolia.read_guard import check_endpoint
from tests.fake_server import FakeAlgolia
from tests.sample_data import ARTICLES, PRODUCTS


@pytest.fixture
def fake():
    return FakeAlgolia()


@pytest.fixture
async def conn(fake):
    c = AlgoliaConnector({"app_id": "APP1", "api_key": "search-key"}, transport=fake.transport())
    await c.connect()
    yield c
    await c.disconnect()


def test_protocols_and_no_vector_port():
    c = AlgoliaConnector({"app_id": "A"})
    assert isinstance(c, DatabaseConnector)
    # No raw-vector query exists on Algolia, so the typed port is absent, not faked.
    assert not isinstance(c, SupportsVectorSearch)
    assert CAPABILITIES.vector_search is False
    params = inspect.signature(AlgoliaConnector.analyze_column).parameters
    assert all(p in params for p in ANALYZE_COLUMN_PARAMS)


def test_reads_go_to_the_dsn_host():
    assert AlgoliaConnector({"app_id": "APP1"})._base_url() == "https://APP1-dsn.algolia.net"
    with pytest.raises(ValueError):
        AlgoliaConnector({})._base_url()


async def test_auth_headers(conn, fake):
    headers = fake.requests[-1][3]
    assert headers["x-algolia-application-id"] == "APP1"
    assert headers["x-algolia-api-key"] == "search-key"


async def test_list_and_describe(conn):
    assert [t["name"] for t in await conn.list_tables()] == ["articles", "products"]
    schema = await conn.describe_table("products")
    cols = {c.name: c for c in schema.columns}
    assert cols["objectID"].primary_key
    assert cols["price"].data_type == "float" and cols["price"].roles == ["filterable", "facetable"]
    assert cols["name"].roles == ["searchable", "filterable", "facetable"]
    assert cols["name"].description == "searchable, filterable, facetable"
    assert schema.row_count == len(PRODUCTS)


async def test_search_only_key_falls_back_to_configured_indexes():
    fake = FakeAlgolia(deny=("/1/indexes", "/settings"))
    c = AlgoliaConnector({"app_id": "A", "api_key": "k", "indexes": ["products"]},
                         transport=fake.transport())
    await c.connect()
    assert [t["name"] for t in await c.list_tables()] == ["products"]
    schema = await c.describe_table("products")  # settings refused -> no roles, still works
    assert {c.name for c in schema.columns} >= {"objectID", "price"}


async def test_search_sends_analytics_off_and_strips_highlights(conn, fake):
    resp = await conn.execute({"index": "products", "query": ""}, max_rows=3)
    method, path, body, _ = fake.requests[-1]
    assert (method, path) == ("POST", "/1/indexes/products/query")
    assert body == {"query": "", "hitsPerPage": 3, "analytics": False, "clickAnalytics": False}
    assert resp.row_count == 3 and resp.truncated and resp.total_row_count == len(PRODUCTS)
    assert "_highlightResult" not in resp.columns


async def test_facets_become_rows(conn):
    resp = await conn.execute({"index": "products", "query": "", "hitsPerPage": 0,
                               "facets": ["category", "price"]})
    cats = {r["value"]: r["count"] for r in resp.rows if r["facet"] == "category"}
    assert cats["tents"] == 3 and sum(cats.values()) == len(PRODUCTS)
    price = next(r for r in resp.rows if r["facet"] == "price" and "min" in r)
    assert price["min"] == 39.0 and price["max"] == 529.0
    assert resp.truncated is False


async def test_offset_uses_offset_length(conn, fake):
    await conn.execute({"index": "products", "query": ""}, offset=5, max_rows=4)
    body = fake.requests[-1][2]
    assert body["offset"] == 5 and body["length"] == 4 and "hitsPerPage" not in body


async def test_order_by_is_refused_with_a_reason(conn):
    with pytest.raises(ValueError, match="replica"):
        await conn.execute({"index": "products", "query": ""}, order_by="price")


async def test_browse_pages_by_cursor(conn):
    first = await conn.execute({"op": "browse", "index": "articles", "hitsPerPage": 5})
    assert first.row_count == 5 and first.next_cursor == "5" and first.truncated
    second = await conn.execute({"op": "browse", "index": "articles", "hitsPerPage": 10},
                                cursor=first.next_cursor)
    assert second.row_count == len(ARTICLES) - 5 and second.next_cursor is None


async def test_facet_search(conn, fake):
    resp = await conn.execute({"op": "facet_search", "index": "products",
                               "facetName": "brand", "facetQuery": "rid"})
    assert resp.rows == [{"facet": "brand", "value": "Ridgeline", "count": 4}]
    assert fake.requests[-1][1] == "/1/indexes/products/facets/brand/query"


async def test_refused_query_sends_nothing(conn, fake):
    before = len(fake.requests)
    with pytest.raises(ReadOnlyViolationError):
        await conn.execute({"op": "deleteBy", "index": "products", "filters": "x:1"})
    assert len(fake.requests) == before


async def test_analyze_column(conn):
    env = await conn.analyze_column("products", "brand", top_n=2, schema=None)
    assert env["row_count"] == len(PRODUCTS) and env["distinct_count"] == 6
    assert env["null_count"] is None and env["null_count_skipped_reason"]
    assert len(env["top_values"]) == 2
    num = await conn.analyze_column("products", "price", where_clause="in_stock:true")
    assert num["max"] == 529.0 and num["inferred_type"] == "numeric"
    with pytest.raises(ValueError, match="not facetable"):
        await conn.analyze_column("products", "description")


async def test_metadata(conn):
    stats = await conn.get_database_stats()
    assert stats.table_count == 2 and stats.extra["records"] == len(PRODUCTS) + len(ARTICLES)
    assert await conn.count_rows("articles") == len(ARTICLES)
    assert (await conn.sample("products", 2)).row_count == 2
    assert (await conn.get_table_stats("products")).row_count == len(PRODUCTS)
    assert "Algolia" in await conn.get_version()


async def test_every_request_was_a_read(conn, fake):
    await conn.list_tables()
    await conn.describe_table("products")
    await conn.execute({"index": "products", "query": "", "facets": ["brand"]})
    await conn.execute({"op": "browse", "index": "products"})
    await conn.analyze_column("products", "price")
    for method, path, _, _ in fake.requests:
        check_endpoint(method, path)


async def test_read_rows_pages_with_offset_and_length(conn, fake):
    """Non-native grids are paged through read_rows; without it, opening an
    Algolia index in the grid fails."""
    page = await conn.read_rows("products", limit=2, offset=1)
    body = fake.requests[-1][2]
    assert body["offset"] == 1 and body["length"] == 2 and body["analytics"] is False
    assert [r["objectID"] for r in page.rows] == [p["id"] for p in PRODUCTS[1:3]]
    assert "_highlightResult" not in page.rows[0]
    first = await conn.read_rows("products", limit=2)
    assert [r["objectID"] for r in first.rows] == [p["id"] for p in PRODUCTS[:2]]
    assert first.truncated is True


async def test_read_rows_refuses_sort_and_bad_args(conn):
    with pytest.raises(ValueError, match="replica"):
        await conn.read_rows("products", limit=5, order_by="price")
    with pytest.raises(ValueError, match="limit"):
        await conn.read_rows("products", limit=True)
    with pytest.raises(ValueError, match="offset"):
        await conn.read_rows("products", limit=5, offset=-1)
    with pytest.raises(ValueError, match="invalid Algolia index name"):
        await conn.read_rows("../keys", limit=5)


async def test_describe_says_what_each_attribute_can_be_used_for(fake):
    """Symptom: Algolia chat declined — the schema the author saw did not say
    which attributes the index can search, filter or count per value, so it
    filtered on attributes the index does not declare and got nothing back."""
    settings = {"attributesForFaceting": ["filterOnly(in_stock)", "afterDistinct(searchable(brand))", "tags"],
                "searchableAttributes": ["name,description", "unordered(category)"],
                "numericAttributesForFiltering": ["equalOnly(price)"]}
    original = fake.handle

    def handle(request):
        if request.url.raw_path.decode().endswith("/settings"):
            import httpx
            return httpx.Response(200, json=settings)
        return original(request)

    fake.handle = handle
    c = AlgoliaConnector({"app_id": "APP1", "api_key": "k"}, transport=fake.transport())
    await c.connect()
    cols = {x.name: x.roles for x in (await c.describe_table("products")).columns}
    await c.disconnect()
    assert cols["in_stock"] == ["filterable"]
    assert cols["brand"] == ["filterable", "facetable"]
    assert cols["tags"] == ["filterable", "facetable"]
    assert cols["name"] == ["searchable"] and cols["description"] == ["searchable"]
    assert cols["category"] == ["searchable"]
    assert cols["price"] == ["filterable"]          # listed for numeric filtering


async def test_without_searchable_attributes_every_text_attribute_is_searchable(fake):
    original = fake.handle

    def handle(request):
        if request.url.raw_path.decode().endswith("/settings"):
            import httpx
            return httpx.Response(200, json={"attributesForFaceting": []})
        return original(request)

    fake.handle = handle
    c = AlgoliaConnector({"app_id": "APP1", "api_key": "k"}, transport=fake.transport())
    await c.connect()
    cols = {x.name: x for x in (await c.describe_table("products")).columns}
    await c.disconnect()
    assert cols["name"].roles == ["searchable"]
    assert cols["price"].roles == ["filterable"]    # numeric attributes filter by default


async def test_unreadable_settings_leave_roles_unknown():
    fake = FakeAlgolia(deny=("/settings",))
    c = AlgoliaConnector({"app_id": "A", "api_key": "k"}, transport=fake.transport())
    await c.connect()
    cols = (await c.describe_table("products")).columns
    await c.disconnect()
    assert all(x.roles is None for x in cols)


async def test_a_count_only_search_comes_back_as_a_row(conn):
    """Symptom: "how many …" on Algolia showed "no renderable result" — a
    hitsPerPage 0 search answers only in nbHits, which was reported as a total
    beside zero rows."""
    resp = await conn.execute({"index": "products", "query": "", "hitsPerPage": 0})
    assert resp.columns == ["count"] and resp.rows == [{"count": len(PRODUCTS)}]
    assert resp.truncated is False


async def test_facets_the_index_does_not_declare_raise_with_the_reason(conn):
    with pytest.raises(ValueError, match="declares for faceting"):
        await conn.execute({"index": "products", "query": "", "hitsPerPage": 0, "facets": ["sku"]})


async def test_approximate_or_capped_counts_are_marked_partial(conn, fake):
    original = fake._search

    def approx(records, body):
        out = original(records, body)
        out["exhaustive"] = {"nbHits": False}
        return out

    fake._search = approx
    resp = await conn.execute({"index": "products", "query": "", "hitsPerPage": 0})
    assert resp.rows == [{"count": len(PRODUCTS)}] and resp.truncated is True
    fake._search = original
    capped = await conn.execute({"index": "products", "query": "", "hitsPerPage": 0,
                                 "facets": ["brand"], "maxValuesPerFacet": 2})
    assert capped.truncated is True
