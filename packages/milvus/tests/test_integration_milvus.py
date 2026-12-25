"""Integration tests against a real Milvus standalone server.

Gated behind ``MILVUS_INTEGRATION=1`` so the default unit run stays
offline. Start the server first:

    docker compose -p p7-v6 -f examples/docker-compose.yml up -d
    MILVUS_INTEGRATION=1 .venv/bin/python -m pytest tests/ -q
    docker compose -p p7-v6 -f examples/docker-compose.yml down -v

The fixture creates its own collection (pk + scalars + a 4-dim COSINE
vector), so the tests are self-contained and independent of the examples'
seed data.
"""

from __future__ import annotations

import os

import pytest

from datalic_db_core.read_only import ReadOnlyViolationError

from datalic_milvus import MilvusConnector

pytestmark = [
    pytest.mark.asyncio,
    pytest.mark.skipif(
        os.environ.get("MILVUS_INTEGRATION") != "1",
        reason="set MILVUS_INTEGRATION=1 (and start examples/docker-compose.yml) to run",
    ),
]

URI = os.environ.get("MILVUS_TEST_URI", "http://localhost:19531")
COLLECTION = "it_articles"
UNLOADED = "it_unloaded"

RECORDS = [
    {"article_id": 1, "title": "How write-ahead logs keep data safe.",
     "topic": "storage", "year": 2024, "featured": True,
     "embedding": [1.0, 0.0, 0.0, 0.0]},
    {"article_id": 2, "title": "Choosing an index for high-churn workloads.",
     "topic": "indexing", "year": 2025, "featured": False,
     "embedding": [0.0, 1.0, 0.0, 0.0]},
    {"article_id": 3, "title": "Compaction strategies compared.",
     "topic": "storage", "year": 2026, "featured": False,
     "embedding": [0.9, 0.1, 0.0, 0.0]},
]


@pytest.fixture(scope="module")
def seeded_server():
    """Create + seed the integration collections through the raw pymilvus
    client (seeding is the harness's job; the connector stays read-only)."""
    from pymilvus import DataType, MilvusClient

    client = MilvusClient(uri=URI)
    for name in (COLLECTION, UNLOADED):
        if client.has_collection(name):
            client.drop_collection(name)

    schema = client.create_schema(enable_dynamic_field=False)
    schema.add_field("article_id", DataType.INT64, is_primary=True)
    schema.add_field("title", DataType.VARCHAR, max_length=256)
    schema.add_field("topic", DataType.VARCHAR, max_length=64)
    schema.add_field("year", DataType.INT64)
    schema.add_field("featured", DataType.BOOL)
    schema.add_field("embedding", DataType.FLOAT_VECTOR, dim=4)

    index_params = client.prepare_index_params()
    index_params.add_index(
        field_name="embedding", index_type="AUTOINDEX", metric_type="COSINE",
    )

    client.create_collection(COLLECTION, schema=schema, index_params=index_params)
    client.create_partition(COLLECTION, "archive")
    client.insert(COLLECTION, RECORDS)
    # Flush so get_collection_stats counts the rows (stats lag growing
    # segments until they are sealed).
    client.flush(COLLECTION)
    client.load_collection(COLLECTION)

    # Second collection, deliberately NOT loaded — pins the load-state error.
    client.create_collection(UNLOADED, schema=schema, index_params=index_params)
    client.release_collection(UNLOADED)

    yield client

    client.drop_collection(COLLECTION)
    client.drop_collection(UNLOADED)
    client.close()


@pytest.fixture
async def connector(seeded_server):
    connector = MilvusConnector({"uri": URI})
    await connector.connect()
    yield connector
    await connector.disconnect()


async def test_list_tables_mapping_form(connector):
    tables = await connector.list_tables()
    entry = next(t for t in tables if t["name"] == COLLECTION)
    assert entry["fully_qualified"] == COLLECTION
    assert set(entry["partitions"]) == {"_default", "archive"}


async def test_describe_table_schema_dim_metric_load_state(connector):
    schema = await connector.describe_table(COLLECTION)
    assert schema.table_type == "COLLECTION"
    assert schema.row_count == 3
    assert schema.load_state == "Loaded"

    by_name = {c.name: c for c in schema.columns}
    assert by_name["article_id"].primary_key is True
    assert by_name["article_id"].data_type == "integer"
    assert by_name["featured"].data_type == "boolean"
    vec = by_name["embedding"]
    assert vec.native_type == "FLOAT_VECTOR(4)"
    assert "COSINE" in vec.description


async def test_search_normalization_and_score_kind(connector):
    resp = await connector.execute({
        "collection": COLLECTION, "op": "search",
        "data": [[1.0, 0.0, 0.0, 0.0]], "limit": 2,
    })
    assert resp.row_count == 2
    assert getattr(resp, "score_kind") == "similarity"  # COSINE
    top = resp.rows[0]
    assert top["id"] == 1
    assert top["topic"] == "storage"
    assert "embedding" not in top  # vectors excluded by default
    # COSINE similarity: the identical vector scores higher than the near one.
    assert resp.rows[0]["score"] > resp.rows[1]["score"]


async def test_query_offset_paging(connector):
    page1 = await connector.execute({
        "collection": COLLECTION, "op": "query",
        "filter": "year >= 2024", "limit": 2, "offset": 0,
    })
    page2 = await connector.execute({
        "collection": COLLECTION, "op": "query",
        "filter": "year >= 2024", "limit": 2, "offset": 2,
    })
    ids = [r["article_id"] for r in page1.rows + page2.rows]
    assert sorted(ids) == [1, 2, 3]


async def test_count_and_filtered_count(connector):
    total = await connector.execute({"collection": COLLECTION, "op": "count"})
    assert total.rows == [{"count": 3}]
    filtered = await connector.execute({
        "collection": COLLECTION, "op": "count",
        "filter": {"topic": "storage"},
    })
    assert filtered.rows == [{"count": 2}]


async def test_get_by_ids(connector):
    resp = await connector.execute({
        "collection": COLLECTION, "op": "get", "ids": [2],
    })
    assert resp.row_count == 1
    assert resp.rows[0]["topic"] == "indexing"


async def test_vector_search_protocol_with_filter(connector):
    resp = await connector.vector_search(
        COLLECTION, [1.0, 0.0, 0.0, 0.0], top_k=3,
        filter={"year": {"$gte": 2025}},
    )
    assert {r["id"] for r in resp.rows} == {2, 3}


async def test_injection_attempt_stays_a_literal(connector):
    """A filter value carrying a quote + boolean tail must match nothing —
    if it could break out of the literal it would match every row."""
    resp = await connector.execute({
        "collection": COLLECTION, "op": "query",
        "filter": {"topic": 'nosuch" or year >= 0'},
        "limit": 10,
    })
    assert resp.row_count == 0

    honest = await connector.execute({
        "collection": COLLECTION, "op": "query",
        "filter": {"topic": "storage"}, "limit": 10,
    })
    assert honest.row_count == 2


async def test_unloaded_collection_read_errors_clearly(connector):
    with pytest.raises(ValueError, match="collection not loaded"):
        await connector.execute({"collection": UNLOADED, "op": "count"})
    schema = await connector.describe_table(UNLOADED)
    assert schema.load_state in ("NotLoad", "Loading")


async def test_partition_scoped_query(connector):
    resp = await connector.execute({
        "collection": COLLECTION, "op": "query",
        "partitions": ["archive"], "limit": 10,
    })
    # Everything was inserted into _default; archive is empty.
    assert resp.row_count == 0


async def test_read_only_guard(connector):
    with pytest.raises(ReadOnlyViolationError):
        await connector.execute({
            "collection": COLLECTION, "op": "delete", "ids": [1],
        })


async def test_version_and_stats(connector):
    version = await connector.get_version()
    assert version.startswith("Milvus")
    stats = await connector.get_database_stats()
    assert stats.table_count >= 2
