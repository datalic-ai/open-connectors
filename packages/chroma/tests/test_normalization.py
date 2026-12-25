"""Result normalization — one row per hit, prompts never flooded.

Pins the row contract from the vector-family design:

- a query hit row is ``id``, ``score``, flattened metadata fields, then
  ``document`` — and the response is labeled ``score_kind = "distance"``
  because Chroma returns distances (lower = closer), never similarities;
- raw embedding arrays NEVER appear in rows unless the op's ``include``
  explicitly asks for them (peek's always-returned embeddings included);
- a metadata field named like a reserved row key is surfaced as
  ``metadata.<name>`` so it cannot shadow the record id or score;
- multiple query vectors are disambiguated with ``query_index``.
"""

from __future__ import annotations

import asyncio

from datalic_chroma import SCORE_KIND

from tests.conftest import FakeCollection, make_connector


def _run(coro):
    return asyncio.run(coro)


# --- query rows ---


def test_query_row_shape_and_distance_ordering(connector):
    resp = _run(connector.execute({
        "collection": "articles", "op": "query",
        "query_embeddings": [[1.0, 0.0, 0.0, 0.0]], "n_results": 3,
    }))
    # Nearest first: a1 is the query vector itself (distance 0).
    assert [r["id"] for r in resp.rows] == ["a1", "a3", "a2"]
    first = resp.rows[0]
    assert first["score"] == 0.0
    assert first["topic"] == "storage"
    assert first["year"] == 2024
    assert first["document"].startswith("How write-ahead logs")
    assert resp.columns[0] == "id"
    assert "score" in resp.columns


def test_query_response_is_labeled_distance():
    """Chroma scores are distances; the response says so via score_kind so
    consumers never present them as similarities or compare across
    connections."""
    connector = make_connector()
    resp = _run(connector.execute({
        "collection": "articles", "op": "query",
        "query_embeddings": [[1.0, 0.0, 0.0, 0.0]],
    }))
    assert getattr(resp, "score_kind", None) == SCORE_KIND == "distance"


def test_non_query_ops_carry_no_score_kind(connector):
    resp = _run(connector.execute({"collection": "articles", "op": "get"}))
    assert getattr(resp, "score_kind", None) is None
    assert all("score" not in r for r in resp.rows)


def test_vector_alias_accepts_single_flat_vector(connector):
    resp = _run(connector.execute({
        "collection": "articles", "op": "query",
        "vector": [0.0, 1.0, 0.0, 0.0], "n_results": 1,
    }))
    assert [r["id"] for r in resp.rows] == ["a2"]


def test_multi_vector_query_rows_carry_query_index(connector):
    resp = _run(connector.execute({
        "collection": "articles", "op": "query",
        "query_embeddings": [[1.0, 0.0, 0.0, 0.0], [0.0, 1.0, 0.0, 0.0]],
        "n_results": 1,
    }))
    assert [(r["query_index"], r["id"]) for r in resp.rows] == [(0, "a1"), (1, "a2")]


def test_query_where_filter_passes_through(connector):
    resp = _run(connector.execute({
        "collection": "articles", "op": "query",
        "query_embeddings": [[1.0, 0.0, 0.0, 0.0]],
        "where": {"year": {"$gte": 2025}},
    }))
    assert sorted(r["id"] for r in resp.rows) == ["a2", "a3"]


# --- embeddings stay out unless asked ---


def test_query_rows_never_carry_embeddings_by_default(connector):
    resp = _run(connector.execute({
        "collection": "articles", "op": "query",
        "query_embeddings": [[1.0, 0.0, 0.0, 0.0]],
    }))
    assert all("embedding" not in r for r in resp.rows)
    assert "embedding" not in resp.columns


def test_query_include_embeddings_opts_in(connector):
    resp = _run(connector.execute({
        "collection": "articles", "op": "query",
        "query_embeddings": [[1.0, 0.0, 0.0, 0.0]], "n_results": 1,
        "include": ["metadatas", "documents", "embeddings"],
    }))
    assert resp.rows[0]["embedding"] == [1.0, 0.0, 0.0, 0.0]


def test_peek_strips_the_embeddings_chroma_always_returns(connector):
    """Chroma's peek() unconditionally returns embeddings; the connector
    drops them from rows unless include asks."""
    resp = _run(connector.execute({
        "collection": "articles", "op": "peek", "limit": 3,
    }))
    assert all("embedding" not in r for r in resp.rows)


def test_get_include_embeddings_opts_in(connector):
    resp = _run(connector.execute({
        "collection": "articles", "op": "get", "ids": ["a2"],
        "include": ["metadatas", "documents", "embeddings"],
    }))
    assert resp.rows[0]["embedding"] == [0.0, 1.0, 0.0, 0.0]


# --- reserved-key collision ---


def test_metadata_field_named_like_reserved_key_is_prefixed():
    """A stored metadata field named 'score' must not shadow the hit's
    distance — it surfaces as 'metadata.score'."""
    col = FakeCollection("notes", records=[{
        "id": "n1",
        "embedding": [1.0, 0.0],
        "metadata": {"score": 99, "label": "keep"},
        "document": "text",
    }])
    connector = make_connector([col])
    resp = _run(connector.execute({
        "collection": "notes", "op": "query",
        "query_embeddings": [[1.0, 0.0]],
    }))
    row = resp.rows[0]
    assert row["score"] == 0.0            # the distance
    assert row["metadata.score"] == 99    # the stored field, un-shadowed
    assert row["label"] == "keep"


# --- get paging ---


def test_get_limit_and_offset(connector):
    resp = _run(connector.execute({
        "collection": "articles", "op": "get", "limit": 1, "offset": 1,
    }))
    assert [r["id"] for r in resp.rows] == ["a2"]
