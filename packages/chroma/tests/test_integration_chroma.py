"""Integration — the connector against a real Chroma server.

Needs a running server (``docker compose -p p7-v2 -f examples/docker-compose.yml
up -d``) and ``CHROMA_INTEGRATION=1``; otherwise the whole module skips.
Host/port default to the examples' compose mapping and can be overridden with
``CHROMA_TEST_HOST`` / ``CHROMA_TEST_PORT``.

Seeds a throwaway collection through the raw chromadb client (writing is the
harness's job — the connector under test stays read-only), then drives the
whole read surface: register → list → describe → metadata get → vector query
→ count → read-only refusal → scoped execution.
"""

from __future__ import annotations

import os
import uuid

import pytest

import chromadb

from datalic_db_core.read_only import ReadOnlyViolationError

from datalic_chroma import ChromaConnector


pytestmark = pytest.mark.skipif(
    os.environ.get("CHROMA_INTEGRATION") != "1",
    reason=(
        "set CHROMA_INTEGRATION=1 with a running Chroma server "
        "(docker compose -p p7-v2 -f examples/docker-compose.yml up -d)"
    ),
)

HOST = os.environ.get("CHROMA_TEST_HOST", "localhost")
PORT = int(os.environ.get("CHROMA_TEST_PORT", "18001"))

RECORDS = [
    ("it1", [1.0, 0.0, 0.0, 0.0], {"kind": "alpha", "rank": 1}, "first item"),
    ("it2", [0.0, 1.0, 0.0, 0.0], {"kind": "beta", "rank": 2}, "second item"),
    ("it3", [0.9, 0.1, 0.0, 0.0], {"kind": "alpha", "rank": 3}, "third item"),
]


@pytest.fixture(scope="module")
def seeded_collection():
    client = chromadb.HttpClient(host=HOST, port=PORT)
    name = f"it_{uuid.uuid4().hex[:8]}"
    col = client.create_collection(name, metadata={"hnsw:space": "l2"})
    col.add(
        ids=[r[0] for r in RECORDS],
        embeddings=[r[1] for r in RECORDS],
        metadatas=[r[2] for r in RECORDS],
        documents=[r[3] for r in RECORDS],
    )
    yield name
    client.delete_collection(name)


@pytest.fixture()
def connector(seeded_collection):
    return ChromaConnector({"host": HOST, "port": PORT})


@pytest.mark.asyncio
async def test_connect_and_heartbeat(connector):
    assert await connector.test_connection() is True


@pytest.mark.asyncio
async def test_list_tables_sees_seeded_collection(connector, seeded_collection):
    await connector.connect()
    names = [t["name"] for t in await connector.list_tables()]
    assert seeded_collection in names


@pytest.mark.asyncio
async def test_describe_table_reports_dimension_metric_count(connector, seeded_collection):
    await connector.connect()
    schema = await connector.describe_table(seeded_collection)
    assert schema.row_count == 3
    embedding = next(c for c in schema.columns if c.name == "embedding")
    assert embedding.native_type == "vector(4)"
    assert "l2" in embedding.description
    by_name = {c.name: c for c in schema.columns}
    assert by_name["kind"].data_type == "string"
    assert by_name["rank"].data_type == "integer"


@pytest.mark.asyncio
async def test_metadata_get(connector, seeded_collection):
    await connector.connect()
    resp = await connector.execute({
        "collection": seeded_collection, "op": "get",
        "where": {"kind": {"$eq": "alpha"}},
    })
    assert sorted(r["id"] for r in resp.rows) == ["it1", "it3"]
    assert all("embedding" not in r for r in resp.rows)


@pytest.mark.asyncio
async def test_vector_query_distances_ordered(connector, seeded_collection):
    await connector.connect()
    resp = await connector.execute({
        "collection": seeded_collection, "op": "query",
        "query_embeddings": [[1.0, 0.0, 0.0, 0.0]], "n_results": 3,
    })
    assert [r["id"] for r in resp.rows] == ["it1", "it3", "it2"]
    scores = [r["score"] for r in resp.rows]
    assert scores == sorted(scores)  # distance: lower = closer
    assert getattr(resp, "score_kind", None) == "distance"


@pytest.mark.asyncio
async def test_vector_search_wrapper(connector, seeded_collection):
    await connector.connect()
    resp = await connector.vector_search(
        seeded_collection, [0.0, 1.0, 0.0, 0.0], top_k=1,
    )
    assert [r["id"] for r in resp.rows] == ["it2"]


@pytest.mark.asyncio
async def test_count_and_peek(connector, seeded_collection):
    await connector.connect()
    count = await connector.execute({"collection": seeded_collection, "op": "count"})
    assert count.rows == [{"count": 3}]
    peek = await connector.execute({
        "collection": seeded_collection, "op": "peek", "limit": 2,
    })
    assert peek.row_count == 2
    assert all("embedding" not in r for r in peek.rows)


@pytest.mark.asyncio
async def test_read_only_refuses_writes(connector, seeded_collection):
    await connector.connect()
    with pytest.raises(ReadOnlyViolationError):
        await connector.execute({
            "collection": seeded_collection, "op": "delete", "ids": ["it1"],
        })


@pytest.mark.asyncio
async def test_execute_scoped_filters_and_masks(connector, seeded_collection):
    await connector.connect()
    scopes = {seeded_collection: {
        "where": {"kind": {"$eq": "alpha"}},
        "fields": ["id", "kind"],
    }}
    resp = await connector.execute_scoped(
        {"collection": seeded_collection, "op": "get"}, scopes
    )
    assert sorted(r["id"] for r in resp.rows) == ["it1", "it3"]
    for row in resp.rows:
        assert set(row) <= {"id", "kind"}


@pytest.mark.asyncio
async def test_get_version_and_stats(connector):
    await connector.connect()
    version = await connector.get_version()
    assert version.startswith("Chroma ")
    stats = await connector.get_database_stats()
    assert stats.database_type == "chroma"
    assert stats.table_count >= 1
