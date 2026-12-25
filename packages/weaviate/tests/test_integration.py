"""Integration tests against a live Weaviate.

Skipped unless WEAVIATE_INTEGRATION_HTTP_PORT is set, e.g.:

    docker compose -p p7-v5 -f examples/docker-compose.yml up -d
    WEAVIATE_INTEGRATION_HTTP_PORT=18080 WEAVIATE_INTEGRATION_GRPC_PORT=50051 \
        .venv/bin/python -m pytest tests/test_integration.py -q
    docker compose -p p7-v5 -f examples/docker-compose.yml down -v

Seeds its own throwaway collections (prefixed ``DatalicIt``) with a raw
async weaviate client, exercises the connector end to end, and deletes
them.
"""

import asyncio
import os

import pytest

import weaviate
from weaviate.classes.config import Configure, DataType, Property
from weaviate.classes.tenants import Tenant

from datalic_weaviate import WeaviateConnector

HTTP_PORT = os.environ.get("WEAVIATE_INTEGRATION_HTTP_PORT")
GRPC_PORT = int(os.environ.get("WEAVIATE_INTEGRATION_GRPC_PORT", "50051"))

pytestmark = pytest.mark.skipif(
    not HTTP_PORT,
    reason="WEAVIATE_INTEGRATION_HTTP_PORT not set (start examples/docker-compose.yml)",
)

ARTICLES = "DatalicItArticles"
TENANTED = "DatalicItTenantDocs"

DOCS = [
    ([0.9, 0.1, 0.0, 0.0], {"title": "Intro to vector search", "lang": "en", "views": 120}),
    ([0.8, 0.2, 0.1, 0.0], {"title": "Weaviate hybrid search in production", "lang": "en", "views": 340}),
    ([0.1, 0.9, 0.1, 0.0], {"title": "Cach dung vector database", "lang": "vi", "views": 45}),
    ([0.0, 0.1, 0.9, 0.1], {"title": "Filter deep dive", "lang": "en", "views": 210}),
    ([0.1, 0.0, 0.8, 0.3], {"title": "Tim kiem ngu nghia", "lang": "vi", "views": 78}),
    ([0.2, 0.2, 0.2, 0.9], {"title": "Scaling similarity search", "lang": "en", "views": 500}),
]


def _raw_client() -> weaviate.WeaviateAsyncClient:
    return weaviate.use_async_with_local(
        host="localhost", port=int(HTTP_PORT), grpc_port=GRPC_PORT,
    )


async def _seed():
    client = _raw_client()
    await client.connect()
    for name in (ARTICLES, TENANTED):
        if await client.collections.exists(name):
            await client.collections.delete(name)

    await client.collections.create(
        ARTICLES,
        properties=[
            Property(name="title", data_type=DataType.TEXT),
            Property(name="lang", data_type=DataType.TEXT),
            Property(name="views", data_type=DataType.INT),
        ],
        vector_config=Configure.Vectors.self_provided(),
    )
    col = client.collections.get(ARTICLES)
    for vector, properties in DOCS:
        await col.data.insert(properties=properties, vector=vector)

    await client.collections.create(
        TENANTED,
        properties=[Property(name="title", data_type=DataType.TEXT)],
        vector_config=Configure.Vectors.self_provided(),
        multi_tenancy_config=Configure.multi_tenancy(enabled=True),
    )
    tcol = client.collections.get(TENANTED)
    await tcol.tenants.create([Tenant(name="acme"), Tenant(name="globex")])
    await tcol.with_tenant("acme").data.insert(
        properties={"title": "acme doc"}, vector=[0.1, 0.2, 0.3, 0.4],
    )
    await client.close()


async def _teardown():
    client = _raw_client()
    await client.connect()
    for name in (ARTICLES, TENANTED):
        if await client.collections.exists(name):
            await client.collections.delete(name)
    await client.close()


@pytest.fixture(scope="module")
def conn():
    loop = asyncio.new_event_loop()
    loop.run_until_complete(_seed())
    connector = WeaviateConnector({
        "host": "localhost", "port": int(HTTP_PORT), "grpc_port": GRPC_PORT,
    })
    loop.run_until_complete(connector.connect())
    yield connector, loop
    loop.run_until_complete(connector.disconnect())
    loop.run_until_complete(_teardown())
    loop.close()


def test_register_list_describe(conn):
    connector, loop = conn
    tables = loop.run_until_complete(connector.list_tables())
    by_name = {t["name"]: t for t in tables}
    assert ARTICLES in by_name
    assert by_name[TENANTED]["multi_tenancy"] is True
    assert by_name[TENANTED]["tenants"] == ["acme", "globex"]

    schema = loop.run_until_complete(connector.describe_table(ARTICLES))
    cols = {c.name: c for c in schema.columns}
    assert schema.row_count == 6
    assert cols["id"].primary_key is True
    # Declared, typed schema — not sampled.
    assert cols["title"].native_type == "text"
    assert cols["title"].data_type == "string"
    assert cols["views"].native_type == "int"
    assert cols["views"].data_type == "integer"
    # Vector column: measured dims + declared metric.
    vec = next(c for c in schema.columns if c.native_type.startswith("vector("))
    assert "4" in vec.native_type and "cosine" in vec.native_type
    assert "vectorizer=none" in vec.description


def test_fetch_pages_by_offset(conn):
    connector, loop = conn
    seen: list[str] = []
    for offset in (0, 2, 4):
        resp = loop.run_until_complete(connector.execute({
            "op": "fetch", "collection": ARTICLES, "limit": 2, "offset": offset,
            "sort": {"path": "views", "ascending": True},
        }))
        assert resp.row_count == 2
        seen.extend(r["id"] for r in resp.rows)
    assert len(seen) == 6
    assert len(set(seen)) == 6  # offset paging never repeats an object


def test_near_vector_with_filter_and_score_kind(conn):
    connector, loop = conn
    resp = loop.run_until_complete(connector.execute({
        "op": "near_vector", "collection": ARTICLES,
        "vector": [0.85, 0.15, 0.05, 0.0], "limit": 3,
        "filters": {"path": "lang", "op": "eq", "value": "en"},
    }))
    assert 0 < resp.row_count <= 3
    for row in resp.rows:
        assert row["lang"] == "en"
        assert row["score_kind"] == "distance"
        assert "vector" not in row
    # Nearest neighbor first: distances ascend.
    distances = [r["score"] for r in resp.rows]
    assert distances == sorted(distances)


def test_bm25_keyword_search(conn):
    connector, loop = conn
    resp = loop.run_until_complete(connector.execute({
        "op": "bm25", "collection": ARTICLES, "query": "hybrid search",
        "limit": 3,
    }))
    assert resp.row_count >= 1
    assert resp.rows[0]["score_kind"] == "similarity"
    assert "hybrid" in resp.rows[0]["title"].lower()


def test_hybrid_fuses_keyword_and_vector(conn):
    connector, loop = conn
    resp = loop.run_until_complete(connector.execute({
        "op": "hybrid", "collection": ARTICLES, "query": "vector search",
        "vector": [0.85, 0.15, 0.05, 0.0], "alpha": 0.5, "limit": 4,
        "filters": {"path": "views", "op": "gte", "value": 100},
    }))
    assert resp.row_count >= 1
    for row in resp.rows:
        assert row["views"] >= 100
        assert row["score_kind"] == "hybrid"


def test_aggregate_group_by_normalized_rows(conn):
    connector, loop = conn
    resp = loop.run_until_complete(connector.execute({
        "op": "aggregate", "collection": ARTICLES, "group_by": "lang",
        "metrics": [{"property": "views", "type": "integer",
                     "metrics": ["count", "mean", "sum"]}],
    }))
    rows = {r["lang"]: r for r in resp.rows}
    assert rows["en"]["total_count"] == 4
    assert rows["en"]["views_sum"] == 1170
    assert rows["vi"]["total_count"] == 2
    assert rows["vi"]["views_sum"] == 123
    assert rows["vi"]["views_mean"] == pytest.approx(61.5)


def test_scoped_read_filters_and_masks_live(conn):
    connector, loop = conn
    scopes = {
        ARTICLES: {
            "filter": [{"path": "lang", "op": "eq", "value": "vi"}],
            "property_includes": ["title", "lang"],
        }
    }
    resp = loop.run_until_complete(connector.execute_scoped(
        {"op": "fetch", "collection": ARTICLES, "limit": 100}, scopes,
    ))
    assert resp.row_count == 2  # only the lang=vi docs
    for row in resp.rows:
        assert row["lang"] == "vi"
        assert "views" not in row  # masked by the projection


def test_tenant_required_error_and_tenant_query(conn):
    connector, loop = conn
    with pytest.raises(ValueError) as exc:
        loop.run_until_complete(connector.execute(
            {"op": "fetch", "collection": TENANTED}
        ))
    assert "acme" in str(exc.value) and "globex" in str(exc.value)

    resp = loop.run_until_complete(connector.execute(
        {"op": "fetch", "collection": TENANTED, "tenant": "acme"}
    ))
    assert resp.row_count == 1
    assert resp.rows[0]["title"] == "acme doc"


def test_write_op_refused_live(conn):
    from datalic_db_core.read_only import ReadOnlyViolationError
    connector, loop = conn
    with pytest.raises(ReadOnlyViolationError):
        loop.run_until_complete(connector.execute(
            {"op": "delete", "collection": ARTICLES}
        ))


def test_stats_and_version(conn):
    connector, loop = conn
    version = loop.run_until_complete(connector.get_version())
    assert version.startswith("Weaviate ")
    stats = loop.run_until_complete(connector.get_database_stats())
    assert stats.table_count >= 2
    assert stats.extra["total_objects"] >= 6
    assert TENANTED in stats.extra["multi_tenant_collections"]
