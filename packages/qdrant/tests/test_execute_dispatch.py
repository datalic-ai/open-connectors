"""execute() op dispatch: each read op hits the right client call and the
result is normalized (id + score + score_kind + flattened payload); unknown
and missing ops raise instead of falling through."""

import asyncio
import json

import pytest
from qdrant_client import models

from datalic_qdrant import QdrantConnector
from tests.fake_client import (
    FakeQdrantClient,
    collection_info,
    record,
    scored_point,
)


def _run(coro):
    return asyncio.new_event_loop().run_until_complete(coro)


def _connector(fake: FakeQdrantClient) -> QdrantConnector:
    conn = QdrantConnector({"host": "localhost"})
    conn._client = fake
    return conn


COSINE_INFO = collection_info(
    models.VectorParams(size=4, distance=models.Distance.COSINE), points_count=3
)


def test_search_dispatches_to_query_points_and_normalizes_rows():
    fake = FakeQdrantClient(
        infos={"articles": COSINE_INFO},
        query_points_result=[
            scored_point(1, 0.91, {"title": "a", "lang": "en"}),
            scored_point(2, 0.72, {"title": "b", "lang": "vi"}),
        ],
    )
    resp = _run(_connector(fake).execute(
        {"op": "search", "collection": "articles", "vector": [0.1, 0.2, 0.3, 0.4]}
    ))
    call = fake.last_call("query_points")
    assert call["collection_name"] == "articles"
    assert call["query"] == [0.1, 0.2, 0.3, 0.4]
    assert resp.row_count == 2
    assert resp.rows[0] == {
        "id": 1, "score": 0.91, "score_kind": "similarity",
        "title": "a", "lang": "en",
    }
    assert resp.columns[:3] == ["id", "score", "score_kind"]
    assert resp.database_type == "qdrant"
    assert resp.query_type == "vector_query"


def test_search_compiles_filter_and_passes_limit_and_using():
    fake = FakeQdrantClient(
        infos={"articles": collection_info(
            {"text": models.VectorParams(size=4, distance=models.Distance.COSINE)}
        )},
    )
    _run(_connector(fake).execute({
        "op": "search", "collection": "articles",
        "vector": [0.1, 0.2, 0.3, 0.4], "limit": 5, "using": "text",
        "filter": {"must": [{"key": "lang", "match": {"value": "en"}}]},
    }))
    call = fake.last_call("query_points")
    assert call["limit"] == 5
    assert call["using"] == "text"
    assert isinstance(call["query_filter"], models.Filter)
    assert call["query_filter"].must[0].key == "lang"


def test_search_rejects_invalid_filter_shape():
    fake = FakeQdrantClient(infos={"articles": COSINE_INFO})
    with pytest.raises(ValueError, match="invalid Qdrant filter"):
        _run(_connector(fake).execute({
            "op": "search", "collection": "articles",
            "vector": [0.1], "filter": {"must": [{"bogus": 1}]},
        }))


def test_search_requires_a_numeric_vector():
    fake = FakeQdrantClient(infos={"articles": COSINE_INFO})
    conn = _connector(fake)
    with pytest.raises(ValueError, match="vector"):
        _run(conn.execute({"op": "search", "collection": "articles"}))
    with pytest.raises(ValueError, match="numbers"):
        _run(conn.execute(
            {"op": "search", "collection": "articles", "vector": ["x"]}
        ))


def test_search_rejects_bool_vector_elements():
    """bool is an int subclass — a [True, False] vector must not slip
    through the numeric check."""
    fake = FakeQdrantClient(infos={"articles": COSINE_INFO})
    with pytest.raises(ValueError, match="numbers"):
        _run(_connector(fake).execute(
            {"op": "search", "collection": "articles", "vector": [True, False]}
        ))


def test_vectors_excluded_from_rows_unless_requested():
    fake = FakeQdrantClient(
        infos={"articles": COSINE_INFO},
        query_points_result=[
            scored_point(1, 0.9, {"title": "a"}, vector=[0.1, 0.2, 0.3, 0.4]),
        ],
    )
    conn = _connector(fake)
    resp = _run(conn.execute(
        {"op": "search", "collection": "articles", "vector": [0.1, 0.2, 0.3, 0.4]}
    ))
    assert "vector" not in resp.rows[0]
    assert fake.last_call("query_points")["with_vectors"] is False

    resp = _run(conn.execute({
        "op": "search", "collection": "articles",
        "vector": [0.1, 0.2, 0.3, 0.4], "with_vectors": True,
    }))
    assert resp.rows[0]["vector"] == [0.1, 0.2, 0.3, 0.4]
    assert fake.last_call("query_points")["with_vectors"] is True


def test_payload_key_colliding_with_synthesized_keys_is_prefixed():
    fake = FakeQdrantClient(
        infos={"articles": COSINE_INFO},
        query_points_result=[scored_point(7, 0.5, {"score": 99, "title": "a"})],
    )
    resp = _run(_connector(fake).execute(
        {"op": "search", "collection": "articles", "vector": [0.1]}
    ))
    assert resp.rows[0]["score"] == 0.5  # the similarity, never the payload
    assert resp.rows[0]["payload_score"] == 99


def test_scroll_dispatches_and_rows_have_no_score():
    fake = FakeQdrantClient(
        scroll_result=([record(1, {"title": "a"}), record(2, {"title": "b"})], None),
    )
    resp = _run(_connector(fake).execute(
        {"op": "scroll", "collection": "articles", "limit": 2}
    ))
    call = fake.last_call("scroll")
    assert call["collection_name"] == "articles"
    assert call["limit"] == 2
    assert resp.rows == [{"id": 1, "title": "a"}, {"id": 2, "title": "b"}]
    assert "score" not in resp.rows[0]


def test_count_dispatches_with_filter():
    fake = FakeQdrantClient(count_result=42)
    resp = _run(_connector(fake).execute({
        "op": "count", "collection": "articles",
        "filter": {"must": [{"key": "lang", "match": {"value": "en"}}]},
    }))
    call = fake.last_call("count")
    assert call["collection_name"] == "articles"
    assert isinstance(call["count_filter"], models.Filter)
    assert call["exact"] is True
    assert resp.rows == [{"count": 42}]
    assert resp.columns == ["count"]


def test_retrieve_dispatches_by_ids():
    fake = FakeQdrantClient(retrieve_result=[record(1, {"title": "a"})])
    resp = _run(_connector(fake).execute(
        {"op": "retrieve", "collection": "articles", "ids": [1]}
    ))
    call = fake.last_call("retrieve")
    assert call["ids"] == [1]
    assert resp.rows == [{"id": 1, "title": "a"}]


def test_retrieve_requires_ids():
    fake = FakeQdrantClient()
    with pytest.raises(ValueError, match="ids"):
        _run(_connector(fake).execute(
            {"op": "retrieve", "collection": "articles"}
        ))


def test_unknown_op_raises():
    fake = FakeQdrantClient()
    with pytest.raises(ValueError, match="unknown op: 'recommend'"):
        _run(_connector(fake).execute(
            {"op": "recommend", "collection": "articles"}
        ))


def test_missing_op_raises():
    fake = FakeQdrantClient()
    with pytest.raises(ValueError, match="must specify an op"):
        _run(_connector(fake).execute({"collection": "articles"}))


def test_missing_collection_raises():
    fake = FakeQdrantClient()
    with pytest.raises(ValueError, match="must specify a collection"):
        _run(_connector(fake).execute({"op": "scroll"}))


def test_collection_name_alias_accepted():
    fake = FakeQdrantClient(scroll_result=([], None))
    _run(_connector(fake).execute(
        {"op": "scroll", "collection_name": "articles"}
    ))
    assert fake.last_call("scroll")["collection_name"] == "articles"


def test_json_string_query_accepted():
    fake = FakeQdrantClient(count_result=1)
    resp = _run(_connector(fake).execute(
        json.dumps({"op": "count", "collection": "articles"})
    ))
    assert resp.rows == [{"count": 1}]


def test_non_dict_query_raises():
    fake = FakeQdrantClient()
    with pytest.raises(ValueError, match="query dict"):
        _run(_connector(fake).execute([1, 2, 3]))


def test_caller_query_dict_is_not_mutated():
    fake = FakeQdrantClient(count_result=0)
    query = {"op": "count", "collection": "articles"}
    _run(_connector(fake).execute(query))
    assert query == {"op": "count", "collection": "articles"}
