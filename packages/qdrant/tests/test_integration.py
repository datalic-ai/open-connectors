"""Integration tests against a live Qdrant.

Skipped unless QDRANT_INTEGRATION_URL is set, e.g.:

    docker compose -p p7-v3 -f examples/docker-compose.yml up -d
    QDRANT_INTEGRATION_URL=http://localhost:16333 .venv/bin/python -m pytest tests/test_integration.py -q

Seeds its own throwaway collections (prefixed ``datalic_it_``) with a raw
AsyncQdrantClient, exercises the connector end to end, and deletes them.
"""

import asyncio
import os

import pytest
from qdrant_client import AsyncQdrantClient, models

from datalic_qdrant import QdrantConnector

URL = os.environ.get("QDRANT_INTEGRATION_URL")

pytestmark = pytest.mark.skipif(
    not URL, reason="QDRANT_INTEGRATION_URL not set (start examples/docker-compose.yml)"
)

COSINE = "datalic_it_cosine"
EUCLID = "datalic_it_euclid"
NAMED = "datalic_it_named"


async def _seed():
    client = AsyncQdrantClient(url=URL)
    for name in (COSINE, EUCLID, NAMED):
        if await client.collection_exists(name):
            await client.delete_collection(name)

    await client.create_collection(
        COSINE, vectors_config=models.VectorParams(size=4, distance=models.Distance.COSINE),
    )
    await client.create_collection(
        EUCLID, vectors_config=models.VectorParams(size=4, distance=models.Distance.EUCLID),
    )
    await client.create_collection(
        NAMED,
        vectors_config={
            "text": models.VectorParams(size=4, distance=models.Distance.COSINE),
            "img": models.VectorParams(size=2, distance=models.Distance.EUCLID),
        },
    )

    points = [
        models.PointStruct(
            id=i,
            vector=[float(i), 1.0, 0.0, 0.0],
            payload={"title": f"doc {i}", "lang": "en" if i % 2 == 0 else "vi",
                     "views": i * 10},
        )
        for i in range(1, 7)
    ]
    await client.upsert(COSINE, points=points, wait=True)
    await client.upsert(EUCLID, points=points, wait=True)
    await client.upsert(
        NAMED,
        points=[
            models.PointStruct(
                id=1,
                vector={"text": [0.1, 0.2, 0.3, 0.4], "img": [0.5, 0.6]},
                payload={"title": "multi"},
            )
        ],
        wait=True,
    )
    await client.close()


async def _teardown():
    client = AsyncQdrantClient(url=URL)
    for name in (COSINE, EUCLID, NAMED):
        if await client.collection_exists(name):
            await client.delete_collection(name)
    await client.close()


@pytest.fixture(scope="module")
def conn():
    loop = asyncio.new_event_loop()
    loop.run_until_complete(_seed())
    connector = QdrantConnector({"url": URL})
    loop.run_until_complete(connector.connect())
    yield connector, loop
    loop.run_until_complete(connector.disconnect())
    loop.run_until_complete(_teardown())
    loop.close()


def test_register_list_describe(conn):
    connector, loop = conn
    tables = loop.run_until_complete(connector.list_tables())
    names = [t["name"] for t in tables]
    assert COSINE in names and NAMED in names

    schema = loop.run_until_complete(connector.describe_table(NAMED))
    by_name = {c.name: c for c in schema.columns}
    assert by_name["text"].native_type == "vector(4, Cosine)"
    assert by_name["img"].native_type == "vector(2, Euclid)"

    schema = loop.run_until_complete(connector.describe_table(COSINE))
    assert schema.row_count == 6
    sampled = {c.name for c in schema.columns}
    # Undeclared payload fields discovered from the point sample.
    assert {"title", "lang", "views"} <= sampled


def test_scroll_cursor_pages_the_whole_collection(conn):
    connector, loop = conn
    seen: list = []
    cursor = None
    pages = 0
    while True:
        resp = loop.run_until_complete(connector.execute(
            {"op": "scroll", "collection": COSINE, "limit": 2}, cursor=cursor,
        ))
        seen.extend(r["id"] for r in resp.rows)
        pages += 1
        if resp.next_cursor is None:
            break
        cursor = resp.next_cursor
        assert pages < 10  # safety against a cursor that never terminates
    assert sorted(seen) == [1, 2, 3, 4, 5, 6]
    assert pages >= 3


def test_search_with_filter_and_score_kind(conn):
    connector, loop = conn
    resp = loop.run_until_complete(connector.execute({
        "op": "search", "collection": COSINE, "vector": [1.0, 1.0, 0.0, 0.0],
        "limit": 3,
        "filter": {"must": [{"key": "lang", "match": {"value": "en"}}]},
    }))
    assert 0 < resp.row_count <= 3
    for row in resp.rows:
        assert row["lang"] == "en"
        assert row["score_kind"] == "similarity"
        assert "vector" not in row

    resp = loop.run_until_complete(connector.execute({
        "op": "search", "collection": EUCLID, "vector": [1.0, 1.0, 0.0, 0.0],
        "limit": 1,
    }))
    assert resp.rows[0]["score_kind"] == "distance"


def test_named_vector_search_needs_using(conn):
    connector, loop = conn
    with pytest.raises(ValueError, match="using"):
        loop.run_until_complete(connector.execute({
            "op": "search", "collection": NAMED, "vector": [0.1, 0.2, 0.3, 0.4],
        }))
    resp = loop.run_until_complete(connector.execute({
        "op": "search", "collection": NAMED,
        "vector": [0.1, 0.2, 0.3, 0.4], "using": "text",
    }))
    assert resp.rows[0]["score_kind"] == "similarity"


def test_count_and_retrieve(conn):
    connector, loop = conn
    resp = loop.run_until_complete(connector.execute({
        "op": "count", "collection": COSINE,
        "filter": {"must": [{"key": "views", "range": {"gte": 30}}]},
    }))
    assert resp.rows == [{"count": 4}]

    resp = loop.run_until_complete(connector.execute({
        "op": "retrieve", "collection": COSINE, "ids": [1, 2],
    }))
    assert sorted(r["id"] for r in resp.rows) == [1, 2]


def test_scoped_search_filters_rows_live(conn):
    connector, loop = conn
    scopes = {
        COSINE: {
            "filter": [{"key": "lang", "match": {"value": "vi"}}],
            "payload_includes": ["title", "lang"],
        }
    }
    resp = loop.run_until_complete(connector.execute_scoped(
        {"op": "scroll", "collection": COSINE, "limit": 100}, scopes,
    ))
    assert resp.row_count == 3  # ids 1, 3, 5 are lang=vi
    for row in resp.rows:
        assert row["lang"] == "vi"
        assert "views" not in row  # masked by the payload projection


def test_write_op_refused_live(conn):
    from datalic_db_core.read_only import ReadOnlyViolationError
    connector, loop = conn
    with pytest.raises(ReadOnlyViolationError):
        loop.run_until_complete(connector.execute(
            {"op": "delete", "collection": COSINE, "ids": [1]}
        ))
