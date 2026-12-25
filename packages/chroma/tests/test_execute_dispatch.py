"""execute() op dispatch — the connector's single entry point.

Pins the dispatch contract:

- each read op routes to the matching collection call;
- an unknown / missing op raises ValueError listing the valid ops (never a
  silent fallback);
- a missing collection raises with the op-dict shape in the message;
- an unresolved 'embed_text' key raises — the driver never embeds;
- write ops are refused under read-only mode (the default) and work when
  the connection explicitly opts out of read-only.
"""

from __future__ import annotations

import asyncio

import pytest

from datalic_db_core.read_only import ReadOnlyViolationError

from tests.conftest import make_connector


def _run(coro):
    return asyncio.run(coro)


# --- op routing ---


def test_query_op_routes_to_collection_query(connector):
    resp = _run(connector.execute({
        "collection": "articles", "op": "query",
        "query_embeddings": [[1.0, 0.0, 0.0, 0.0]], "n_results": 2,
    }))
    col = connector._client.get_collection("articles")
    assert col.calls[0][0] == "query"
    assert resp.row_count == 2


def test_get_op_routes_to_collection_get(connector):
    resp = _run(connector.execute({
        "collection": "articles", "op": "get",
        "where": {"topic": {"$eq": "storage"}},
    }))
    col = connector._client.get_collection("articles")
    assert col.calls[0][0] == "get"
    assert sorted(r["id"] for r in resp.rows) == ["a1", "a3"]


def test_count_op_returns_single_count_row(connector):
    resp = _run(connector.execute({"collection": "articles", "op": "count"}))
    assert resp.columns == ["count"]
    assert resp.rows == [{"count": 3}]


def test_peek_op_returns_first_n(connector):
    resp = _run(connector.execute({
        "collection": "articles", "op": "peek", "limit": 2,
    }))
    assert [r["id"] for r in resp.rows] == ["a1", "a2"]


def test_json_string_query_is_accepted(connector):
    resp = _run(connector.execute(
        '{"collection": "articles", "op": "count"}'
    ))
    assert resp.rows == [{"count": 3}]


# --- loud failures ---


def test_unknown_op_raises_listing_valid_ops(connector):
    with pytest.raises(ValueError, match="unknown op: 'scan'") as exc:
        _run(connector.execute({"collection": "articles", "op": "scan"}))
    for op in ("query", "get", "count", "peek"):
        assert op in str(exc.value)


def test_missing_op_raises_listing_valid_ops(connector):
    with pytest.raises(ValueError, match="'op' key"):
        _run(connector.execute({"collection": "articles"}))


def test_missing_collection_raises(connector):
    with pytest.raises(ValueError, match="collection"):
        _run(connector.execute({"op": "count"}))


def test_non_dict_query_raises(connector):
    with pytest.raises(ValueError, match="op dict"):
        _run(connector.execute([{"op": "count"}]))


def test_embed_text_reaching_driver_raises(connector):
    """The driver never embeds. An unresolved embed_text key means the
    resolution layer above failed — a harness bug surfaced loudly."""
    with pytest.raises(ValueError, match="embed_text"):
        _run(connector.execute({
            "collection": "articles", "op": "query",
            "embed_text": "compaction strategies",
        }))


def test_query_without_vector_raises(connector):
    with pytest.raises(ValueError, match="query_embeddings"):
        _run(connector.execute({"collection": "articles", "op": "query"}))


# --- read-only guard ---


@pytest.mark.parametrize("op", ["add", "update", "upsert", "delete"])
def test_write_ops_refused_under_read_only(connector, op):
    with pytest.raises(ReadOnlyViolationError):
        _run(connector.execute({
            "collection": "articles", "op": op, "ids": ["a1"],
        }))


def test_read_only_is_the_default():
    assert make_connector().read_only is True


def test_add_works_when_read_only_disabled():
    connector = make_connector(read_only=False)
    resp = _run(connector.execute({
        "collection": "articles", "op": "add",
        "ids": ["a4"], "embeddings": [[0.0, 0.0, 1.0, 0.0]],
        "metadatas": [{"topic": "caching"}], "documents": ["Cache warm-up."],
    }))
    assert resp.rows == [{"op": "add", "count": 1}]
    assert connector._client.get_collection("articles").count() == 4


def test_unfiltered_delete_refused_even_when_writable():
    connector = make_connector(read_only=False)
    with pytest.raises(ValueError, match="refused"):
        _run(connector.execute({"collection": "articles", "op": "delete"}))
