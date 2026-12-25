"""score_kind labeling: Qdrant returns a similarity for Cosine/Dot metrics
and a distance for Euclid/Manhattan — every search row must carry the label
for the metric of the vector actually searched, and an unknown metric raises
instead of silently mislabeling."""

import asyncio

import pytest
from qdrant_client import models

from datalic_qdrant import QdrantConnector
from datalic_qdrant.connector import _score_kind_for_metric
from tests.fake_client import FakeQdrantClient, collection_info, scored_point


def _run(coro):
    return asyncio.new_event_loop().run_until_complete(coro)


def _search(fake):
    conn = QdrantConnector({"host": "localhost"})
    conn._client = fake
    return _run(conn.execute(
        {"op": "search", "collection": "c", "vector": [0.1, 0.2]}
    ))


@pytest.mark.parametrize("metric,expected", [
    (models.Distance.COSINE, "similarity"),
    (models.Distance.DOT, "similarity"),
    (models.Distance.EUCLID, "distance"),
    (models.Distance.MANHATTAN, "distance"),
])
def test_score_kind_matches_the_collection_metric(metric, expected):
    fake = FakeQdrantClient(
        infos={"c": collection_info(models.VectorParams(size=2, distance=metric))},
        query_points_result=[scored_point(1, 0.5, {})],
    )
    resp = _search(fake)
    assert resp.rows[0]["score_kind"] == expected


def test_unknown_metric_raises_instead_of_defaulting():
    with pytest.raises(ValueError, match="unknown Qdrant distance metric"):
        _score_kind_for_metric("Chebyshev")


def test_named_vector_search_uses_that_vectors_metric():
    infos = {"c": collection_info({
        "text": models.VectorParams(size=2, distance=models.Distance.COSINE),
        "img": models.VectorParams(size=2, distance=models.Distance.EUCLID),
    })}
    conn = QdrantConnector({"host": "localhost"})
    conn._client = FakeQdrantClient(
        infos=infos, query_points_result=[scored_point(1, 0.5, {})]
    )
    resp = _run(conn.execute({
        "op": "search", "collection": "c", "vector": [0.1, 0.2], "using": "text",
    }))
    assert resp.rows[0]["score_kind"] == "similarity"

    conn._client = FakeQdrantClient(
        infos=infos, query_points_result=[scored_point(1, 3.2, {})]
    )
    resp = _run(conn.execute({
        "op": "search", "collection": "c", "vector": [0.1, 0.2], "using": "img",
    }))
    assert resp.rows[0]["score_kind"] == "distance"


def test_multi_vector_collection_without_using_raises():
    fake = FakeQdrantClient(infos={"c": collection_info({
        "text": models.VectorParams(size=2, distance=models.Distance.COSINE),
        "img": models.VectorParams(size=2, distance=models.Distance.EUCLID),
    })})
    conn = QdrantConnector({"host": "localhost"})
    conn._client = fake
    with pytest.raises(ValueError, match="using"):
        _run(conn.execute({"op": "search", "collection": "c", "vector": [0.1, 0.2]}))


def test_unknown_named_vector_raises():
    fake = FakeQdrantClient(infos={"c": collection_info({
        "text": models.VectorParams(size=2, distance=models.Distance.COSINE),
    })})
    conn = QdrantConnector({"host": "localhost"})
    conn._client = fake
    with pytest.raises(ValueError, match="no named vector 'nope'"):
        _run(conn.execute({
            "op": "search", "collection": "c", "vector": [0.1, 0.2], "using": "nope",
        }))
