"""Live test against a real Pinecone project (cloud-only service).

Skipped unless DATALIC_LIVE_PINECONE=1 and PINECONE_API_KEY are set. Read-only
through the connector. The seeded-index checks need the ``datalic-live-test``
index (dimension 8, cosine, 50 records with genre/year/title metadata in
namespace ``demo``), created outside the connector with the pinecone SDK; they
skip when it is absent. Override the name with PINECONE_LIVE_INDEX.

Run: DATALIC_LIVE_PINECONE=1 PINECONE_API_KEY=... ../.venv/bin/python -m pytest tests/test_live_pinecone.py -q
"""

import os

import pytest
from datalic_db_core.read_only import ReadOnlyViolationError

from datalic_pinecone import PineconeConnector

pytestmark = pytest.mark.skipif(
    not (os.environ.get("DATALIC_LIVE_PINECONE") == "1" and os.environ.get("PINECONE_API_KEY")),
    reason="DATALIC_LIVE_PINECONE=1 / PINECONE_API_KEY not set — live Pinecone test skipped",
)

INDEX = os.environ.get("PINECONE_LIVE_INDEX", "datalic-live-test")
TARGET = f"{INDEX}/demo"


@pytest.fixture
async def pc():
    conn = PineconeConnector({"api_key": os.environ["PINECONE_API_KEY"]})
    await conn.connect()
    yield conn
    await conn.disconnect()


async def _seeded(pc):
    names = [e["fully_qualified"] for e in await pc.list_tables()]
    if TARGET not in names:
        pytest.skip(f"{TARGET} not present in this project")


async def test_live_connect_list_describe(pc):
    assert await pc.test_connection() is True
    entries = await pc.list_tables()
    stats = await pc.get_database_stats()
    assert stats.table_count == len([e for e in entries if e["schema"] is None])


async def test_live_seeded_reads(pc):
    await _seeded(pc)
    schema = await pc.describe_table(TARGET)
    assert {"id", "values", "genre", "year", "title"} <= {c.name for c in schema.columns}
    assert await pc.count_rows(TARGET) == 50

    probe = [0.5] * 8
    probe[2] += 2.0  # the seed puts genre i % 5 == 2 ("action") on axis 2
    hits = await pc.execute({"op": "query", "index": TARGET, "vector": probe, "top_k": 5,
                             "filter": {"year": {"$gte": 1990}}})
    scores = [r["score"] for r in hits.rows]
    assert hits.row_count == 5 and scores == sorted(scores, reverse=True)
    assert all(r["year"] >= 1990 for r in hits.rows)

    fetched = await pc.execute({"op": "fetch", "index": TARGET, "ids": ["movie-03", "movie-01"]})
    assert [r["id"] for r in fetched.rows] == ["movie-03", "movie-01"]

    page = await pc.read_rows(TARGET, limit=5, offset=45)
    assert page.row_count == 5 and page.truncated is False
    assert {"genre", "year", "title"} <= set(page.columns)


@pytest.mark.parametrize("op", [
    {"op": "upsert", "vectors": [{"id": "x", "values": [0.1] * 8}]},
    {"op": "delete", "ids": ["movie-01"]},
    {"op": "update", "id": "movie-01", "set_metadata": {"genre": "x"}},
])
async def test_live_writes_refused(pc, op):
    with pytest.raises(ReadOnlyViolationError):
        await pc.execute({**op, "index": TARGET})
