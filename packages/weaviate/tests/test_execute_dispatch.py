"""execute() op dispatch: each read op hits the right client call and the
result is normalized (id + score + score_kind + flattened properties);
unknown and missing ops raise instead of falling through."""

import asyncio
import json

import pytest
from weaviate.classes.query import Filter

from tests.fake_client import (
    FakeWeaviateClient,
    agg_group,
    agg_grouped,
    agg_integer,
    agg_return,
    collection_config,
    make_connector,
    named_vector,
    obj,
)


def _run(coro):
    return asyncio.new_event_loop().run_until_complete(coro)


def _fake_with_articles(**kwargs) -> FakeWeaviateClient:
    fake = FakeWeaviateClient()
    fake.add_collection(
        "Articles",
        config=collection_config(vector_config={"default": named_vector()}),
        **kwargs,
    )
    return fake


def test_near_vector_dispatches_and_normalizes_rows():
    fake = _fake_with_articles(query_objects=[
        obj("11111111-1111-1111-1111-111111111111",
            {"title": "a", "lang": "en"}, distance=0.12),
        obj("22222222-2222-2222-2222-222222222222",
            {"title": "b", "lang": "vi"}, distance=0.55),
    ])
    resp = _run(make_connector(fake).execute({
        "op": "near_vector", "collection": "Articles",
        "vector": [0.1, 0.2, 0.3, 0.4],
    }))
    call = fake.last_call("near_vector")
    assert call["_collection"] == "Articles"
    assert call["near_vector"] == [0.1, 0.2, 0.3, 0.4]
    assert resp.row_count == 2
    assert resp.rows[0] == {
        "id": "11111111-1111-1111-1111-111111111111",
        "score": 0.12, "score_kind": "distance",
        "title": "a", "lang": "en",
    }
    assert resp.columns[:3] == ["id", "score", "score_kind"]
    assert resp.database_type == "weaviate"
    assert resp.query_type == "vector_query"


def test_near_vector_compiles_filter_and_passes_limit():
    fake = _fake_with_articles()
    _run(make_connector(fake).execute({
        "op": "near_vector", "collection": "Articles", "vector": [0.1],
        "limit": 7,
        "filters": {"path": "lang", "op": "eq", "value": "en"},
    }))
    call = fake.last_call("near_vector")
    assert call["limit"] == 7
    assert call["filters"] == Filter.by_property("lang").equal("en")


def test_near_vector_requires_a_numeric_vector():
    fake = _fake_with_articles()
    conn = make_connector(fake)
    with pytest.raises(ValueError, match="vector"):
        _run(conn.execute({"op": "near_vector", "collection": "Articles"}))
    with pytest.raises(ValueError, match="numbers"):
        _run(conn.execute({
            "op": "near_vector", "collection": "Articles",
            "vector": [0.1, True],
        }))


def test_bm25_dispatches_with_query_properties():
    fake = _fake_with_articles(query_objects=[
        obj("33333333-3333-3333-3333-333333333333", {"title": "a"}, score=2.4),
    ])
    resp = _run(make_connector(fake).execute({
        "op": "bm25", "collection": "Articles", "query": "vector db",
        "query_properties": ["title^2", "body"],
    }))
    call = fake.last_call("bm25")
    assert call["query"] == "vector db"
    assert call["query_properties"] == ["title^2", "body"]
    assert resp.rows[0]["score"] == 2.4


def test_bm25_requires_query_text():
    fake = _fake_with_articles()
    with pytest.raises(ValueError, match="bm25"):
        _run(make_connector(fake).execute({"op": "bm25", "collection": "Articles"}))


def test_hybrid_dispatches_with_alpha_and_both_signals():
    fake = _fake_with_articles(query_objects=[
        obj("44444444-4444-4444-4444-444444444444", {"title": "a"}, score=0.87),
    ])
    resp = _run(make_connector(fake).execute({
        "op": "hybrid", "collection": "Articles", "query": "vector db",
        "vector": [0.1, 0.2], "alpha": 0.7,
    }))
    call = fake.last_call("hybrid")
    assert call["query"] == "vector db"
    assert call["vector"] == [0.1, 0.2]
    assert call["alpha"] == 0.7
    assert resp.rows[0]["score"] == 0.87


def test_hybrid_alpha_validation():
    fake = _fake_with_articles()
    conn = make_connector(fake)
    with pytest.raises(ValueError, match="alpha"):
        _run(conn.execute({
            "op": "hybrid", "collection": "Articles", "query": "x",
            "vector": [0.1], "alpha": 1.5,
        }))
    with pytest.raises(ValueError, match="alpha"):
        _run(conn.execute({
            "op": "hybrid", "collection": "Articles", "query": "x",
            "vector": [0.1], "alpha": True,
        }))


def test_hybrid_without_vector_refused_unless_alpha_zero():
    """The driver never embeds: hybrid with a vector share (alpha > 0) and
    no caller vector would need a server-side vectorizer — refused. Pure
    keyword scoring (alpha = 0) needs no vector and passes through."""
    fake = _fake_with_articles()
    conn = make_connector(fake)
    with pytest.raises(ValueError, match="never embeds"):
        _run(conn.execute({
            "op": "hybrid", "collection": "Articles", "query": "vector db",
        }))
    _run(conn.execute({
        "op": "hybrid", "collection": "Articles", "query": "vector db",
        "alpha": 0,
    }))
    call = fake.last_call("hybrid")
    assert call["alpha"] == 0.0
    assert call["vector"] is None


def test_fetch_pages_by_offset_and_sorts():
    fake = _fake_with_articles(query_objects=[
        obj("55555555-5555-5555-5555-555555555555", {"title": "a", "views": 10}),
    ])
    resp = _run(make_connector(fake).execute({
        "op": "fetch", "collection": "Articles", "limit": 2, "offset": 4,
        "sort": {"path": "views", "ascending": False},
    }))
    call = fake.last_call("fetch_objects")
    assert call["limit"] == 2
    assert call["offset"] == 4
    assert call["sort"] is not None
    assert resp.rows[0] == {
        "id": "55555555-5555-5555-5555-555555555555", "title": "a", "views": 10,
    }
    assert "score" not in resp.rows[0]


def test_fetch_honors_grid_order_by_and_offset_arguments():
    fake = _fake_with_articles()
    _run(make_connector(fake).execute(
        {"op": "fetch", "collection": "Articles"},
        order_by="views", order_dir="desc", offset=10,
    ))
    call = fake.last_call("fetch_objects")
    assert call["offset"] == 10
    assert call["sort"] is not None


def test_aggregate_ungrouped_normalizes_to_one_row():
    fake = FakeWeaviateClient()
    fake.add_collection(
        "Articles",
        config=collection_config(),
        aggregate_result=agg_return(
            6, {"views": agg_integer(count=6, mean=215.5, sum_=1293)},
        ),
    )
    resp = _run(make_connector(fake).execute({
        "op": "aggregate", "collection": "Articles",
        "metrics": [{"property": "views", "type": "integer",
                     "metrics": ["count", "mean", "sum"]}],
    }))
    assert resp.rows == [{
        "total_count": 6,
        "views_count": 6, "views_mean": 215.5, "views_sum": 1293,
    }]


def test_aggregate_group_by_normalizes_one_row_per_group():
    fake = FakeWeaviateClient()
    fake.add_collection(
        "Articles",
        config=collection_config(),
        aggregate_result=agg_grouped([
            agg_group("lang", "en", 4, {"views": agg_integer(mean=280.0)}),
            agg_group("lang", "vi", 2, {"views": agg_integer(mean=61.5)}),
        ]),
    )
    resp = _run(make_connector(fake).execute({
        "op": "aggregate", "collection": "Articles", "group_by": "lang",
        "metrics": [{"property": "views", "type": "integer", "metrics": ["mean"]}],
    }))
    call = fake.last_call("over_all")
    assert call["group_by"] is not None
    assert resp.rows == [
        {"lang": "en", "total_count": 4, "views_mean": 280.0},
        {"lang": "vi", "total_count": 2, "views_mean": 61.5},
    ]


def test_aggregate_unknown_metric_and_type_raise():
    fake = FakeWeaviateClient()
    fake.add_collection("Articles", config=collection_config())
    conn = make_connector(fake)
    with pytest.raises(ValueError, match="unknown numeric metric"):
        _run(conn.execute({
            "op": "aggregate", "collection": "Articles",
            "metrics": [{"property": "views", "metrics": ["stddev"]}],
        }))
    with pytest.raises(ValueError, match="unknown metrics type"):
        _run(conn.execute({
            "op": "aggregate", "collection": "Articles",
            "metrics": [{"property": "views", "type": "geo", "metrics": ["count"]}],
        }))


def test_unknown_op_raises_never_falls_through():
    fake = _fake_with_articles()
    with pytest.raises(ValueError, match="unknown op"):
        _run(make_connector(fake).execute(
            {"op": "near_text", "collection": "Articles", "query": "x"}
        ))


def test_missing_op_and_collection_raise():
    fake = _fake_with_articles()
    conn = make_connector(fake)
    with pytest.raises(ValueError, match="must specify an op"):
        _run(conn.execute({"collection": "Articles"}))
    with pytest.raises(ValueError, match="must specify a collection"):
        _run(conn.execute({"op": "fetch"}))


def test_json_string_query_accepted():
    fake = _fake_with_articles()
    _run(make_connector(fake).execute(json.dumps(
        {"op": "fetch", "collection": "Articles", "limit": 1}
    )))
    assert fake.last_call("fetch_objects")["limit"] == 1


def test_limit_defaults_to_max_rows():
    fake = _fake_with_articles()
    _run(make_connector(fake).execute(
        {"op": "fetch", "collection": "Articles"}, max_rows=123,
    ))
    assert fake.last_call("fetch_objects")["limit"] == 123


def test_property_colliding_with_synthetic_key_is_prefixed():
    fake = _fake_with_articles(query_objects=[
        obj("66666666-6666-6666-6666-666666666666",
            {"score": "user-field", "title": "a"}, distance=0.2),
    ])
    resp = _run(make_connector(fake).execute({
        "op": "near_vector", "collection": "Articles", "vector": [0.1],
    }))
    assert resp.rows[0]["score"] == 0.2
    assert resp.rows[0]["property_score"] == "user-field"
