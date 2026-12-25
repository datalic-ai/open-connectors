"""execute() op dispatch: every valid op routes to the right client call,
everything else raises loudly."""

from __future__ import annotations

import json

import pytest


pytestmark = pytest.mark.asyncio


async def test_search_dispatches_to_client_search(connector):
    resp = await connector.execute({
        "collection": "articles", "op": "search",
        "data": [[1.0, 0.0, 0.0, 0.0]], "limit": 2,
    })
    call = next(c for c in connector._client.calls if c[0] == "search")
    assert call[1]["limit"] == 2
    assert resp.row_count == 2
    assert resp.query_type == "vector_query"
    assert resp.database_type == "milvus"


async def test_search_accepts_single_vector_key(connector):
    resp = await connector.execute({
        "collection": "articles", "op": "search",
        "vector": [1.0, 0.0, 0.0, 0.0], "limit": 1,
    })
    assert resp.row_count == 1


async def test_search_filter_dict_is_compiled_before_the_client(connector):
    """The structured filter dict never reaches pymilvus — the client sees
    the compiled, escaped expression string."""
    await connector.execute({
        "collection": "articles", "op": "search",
        "data": [[1.0, 0.0, 0.0, 0.0]],
        "filter": {"topic": 'sto"rage'},
    })
    call = next(c for c in connector._client.calls if c[0] == "search")
    assert call[1]["filter"] == 'topic == "sto\\"rage"'


async def test_search_filter_string_passes_through(connector):
    await connector.execute({
        "collection": "articles", "op": "search",
        "data": [[1.0, 0.0, 0.0, 0.0]],
        "filter": 'year >= 2025',
    })
    call = next(c for c in connector._client.calls if c[0] == "search")
    assert call[1]["filter"] == "year >= 2025"


async def test_query_pages_by_offset(connector):
    resp = await connector.execute({
        "collection": "articles", "op": "query", "limit": 1, "offset": 1,
    })
    call = next(c for c in connector._client.calls if c[0] == "query")
    assert call[1]["limit"] == 1
    assert call[1]["offset"] == 1
    assert resp.row_count == 1
    assert resp.rows[0]["article_id"] == 2


async def test_query_default_output_fields_excludes_vector(connector):
    await connector.execute({"collection": "articles", "op": "query"})
    call = next(c for c in connector._client.calls if c[0] == "query")
    assert call[1]["output_fields"] == [
        "article_id", "title", "topic", "year", "featured",
    ]


async def test_get_by_ids(connector):
    resp = await connector.execute({
        "collection": "articles", "op": "get", "ids": [1, 3],
    })
    assert resp.row_count == 2
    assert {r["article_id"] for r in resp.rows} == {1, 3}


async def test_get_without_ids_raises(connector):
    with pytest.raises(ValueError, match="needs 'ids'"):
        await connector.execute({"collection": "articles", "op": "get"})


async def test_count(connector):
    resp = await connector.execute({"collection": "articles", "op": "count"})
    assert resp.rows == [{"count": 3}]
    call = next(c for c in connector._client.calls if c[0] == "query")
    assert call[1]["output_fields"] == ["count(*)"]


async def test_count_with_filter_compiles(connector):
    await connector.execute({
        "collection": "articles", "op": "count",
        "filter": {"featured": True},
    })
    call = next(c for c in connector._client.calls if c[0] == "query")
    assert call[1]["filter"] == "featured == true"


async def test_unknown_op_raises(connector):
    with pytest.raises(ValueError, match="unknown op: 'explode'"):
        await connector.execute({"collection": "articles", "op": "explode"})


async def test_ddl_shaped_op_is_unknown(connector):
    """DDL is not offered at all — create/drop/load are unknown ops."""
    for op in ("create_collection", "drop_collection", "load", "release"):
        with pytest.raises(ValueError, match="unknown op"):
            await connector.execute({"collection": "articles", "op": op})


async def test_missing_op_raises(connector):
    with pytest.raises(ValueError, match="needs a top-level 'op' key"):
        await connector.execute({"collection": "articles"})


async def test_missing_collection_raises(connector):
    with pytest.raises(ValueError, match="must name a collection"):
        await connector.execute({"op": "count"})


async def test_json_string_accepted(connector):
    resp = await connector.execute(
        json.dumps({"collection": "articles", "op": "count"})
    )
    assert resp.rows == [{"count": 3}]


async def test_non_dict_raises(connector):
    with pytest.raises(ValueError, match="requires an op dict"):
        await connector.execute([1, 2, 3])


async def test_caller_dict_is_not_mutated(connector):
    q = {"collection": "articles", "op": "count"}
    await connector.execute(q)
    assert q == {"collection": "articles", "op": "count"}


async def test_partitions_forwarded(connector):
    await connector.execute({
        "collection": "articles", "op": "query", "partitions": ["archive"],
    })
    call = next(c for c in connector._client.calls if c[0] == "query")
    assert call[1]["partition_names"] == ["archive"]


async def test_bad_partitions_shape_raises(connector):
    with pytest.raises(ValueError, match="partitions must be a list"):
        await connector.execute({
            "collection": "articles", "op": "query", "partitions": "archive",
        })
