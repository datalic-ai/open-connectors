"""Score labeling: every search row states what its score means via
score_kind — near_vector is a raw distance, bm25 a relevance score, hybrid
a fused score. Vectors stay out of rows unless requested."""

import asyncio

from tests.fake_client import (
    FakeWeaviateClient,
    collection_config,
    make_connector,
    named_vector,
    obj,
)


def _run(coro):
    return asyncio.new_event_loop().run_until_complete(coro)


def _fake(objects) -> FakeWeaviateClient:
    fake = FakeWeaviateClient()
    fake.add_collection(
        "Articles",
        config=collection_config(vector_config={"default": named_vector()}),
        query_objects=objects,
    )
    return fake


UUID = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"


def test_near_vector_rows_labeled_distance():
    fake = _fake([obj(UUID, {"title": "a"}, distance=0.31, score=None)])
    resp = _run(make_connector(fake).execute({
        "op": "near_vector", "collection": "Articles", "vector": [0.1],
    }))
    assert resp.rows[0]["score"] == 0.31
    assert resp.rows[0]["score_kind"] == "distance"


def test_bm25_rows_labeled_similarity():
    fake = _fake([obj(UUID, {"title": "a"}, score=3.7)])
    resp = _run(make_connector(fake).execute({
        "op": "bm25", "collection": "Articles", "query": "a",
    }))
    assert resp.rows[0]["score"] == 3.7
    assert resp.rows[0]["score_kind"] == "similarity"


def test_hybrid_rows_labeled_hybrid():
    """Hybrid returns one fused BM25+vector score — labeled "hybrid" so
    consumers never compare it against a distance or a plain relevance
    score from another query."""
    fake = _fake([obj(UUID, {"title": "a"}, score=0.66)])
    resp = _run(make_connector(fake).execute({
        "op": "hybrid", "collection": "Articles", "query": "a",
        "vector": [0.1], "alpha": 0.5,
    }))
    assert resp.rows[0]["score"] == 0.66
    assert resp.rows[0]["score_kind"] == "hybrid"


def test_vectors_excluded_unless_requested():
    vec = {"default": [0.1, 0.2, 0.3]}
    fake = _fake([obj(UUID, {"title": "a"}, distance=0.2, vector=vec)])
    conn = make_connector(fake)

    resp = _run(conn.execute({
        "op": "near_vector", "collection": "Articles", "vector": [0.1],
    }))
    assert "vector" not in resp.rows[0]
    assert fake.last_call("near_vector")["include_vector"] is False

    resp = _run(conn.execute({
        "op": "near_vector", "collection": "Articles", "vector": [0.1],
        "include_vector": True,
    }))
    assert resp.rows[0]["vector"] == vec
    assert fake.last_call("near_vector")["include_vector"] is True


def test_fetch_rows_carry_no_score_keys():
    fake = _fake([obj(UUID, {"title": "a"})])
    resp = _run(make_connector(fake).execute({
        "op": "fetch", "collection": "Articles",
    }))
    assert "score" not in resp.rows[0]
    assert "score_kind" not in resp.rows[0]
