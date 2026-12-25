"""execute_scoped: reads of a scoped collection get the policy expression
AND-merged in, output_fields forced to the visible scalar fields, partition
allow-lists enforced, `get` rewritten through the injection-safe compiler,
and writes/vector requests refused — fail closed everywhere."""

from __future__ import annotations

import pytest

from tests.conftest import make_connector

pytestmark = pytest.mark.asyncio


SCOPE = {
    "expr": 'topic == "storage"',
    "fields": ["article_id", "topic", "year"],
    "partitions": None,
}


def scoped(**overrides):
    scope = {**SCOPE, **overrides}
    return {"articles": scope}


async def test_unscoped_collection_delegates_to_plain_execute():
    connector = make_connector()
    resp = await connector.execute_scoped(
        {"collection": "articles", "op": "count"}, scopes={},
    )
    assert resp.rows == [{"count": 3}]
    call = next(c for c in connector._client.calls if c[0] == "query")
    assert call[1]["filter"] == ""  # no policy touched the read


async def test_query_gets_expr_and_forced_output_fields():
    connector = make_connector()
    await connector.execute_scoped(
        {"collection": "articles", "op": "query", "limit": 10},
        scopes=scoped(),
    )
    call = next(c for c in connector._client.calls if c[0] == "query")
    assert call[1]["filter"] == 'topic == "storage"'
    assert call[1]["output_fields"] == ["article_id", "topic", "year"]


async def test_user_filter_and_merged_both_parenthesized():
    connector = make_connector()
    await connector.execute_scoped(
        {"collection": "articles", "op": "query",
         "filter": "year >= 2024 or featured == true"},
        scopes=scoped(),
    )
    call = next(c for c in connector._client.calls if c[0] == "query")
    assert call[1]["filter"] == (
        '(year >= 2024 or featured == true) and (topic == "storage")'
    )


async def test_user_filter_dict_compiled_then_merged():
    connector = make_connector()
    await connector.execute_scoped(
        {"collection": "articles", "op": "query",
         "filter": {"year": {"$gte": 2024}}},
        scopes=scoped(),
    )
    call = next(c for c in connector._client.calls if c[0] == "query")
    assert call[1]["filter"] == '(year >= 2024) and (topic == "storage")'


async def test_search_scoped_rows_masked():
    connector = make_connector()
    resp = await connector.execute_scoped(
        {"collection": "articles", "op": "search",
         "data": [[1.0, 0.0, 0.0, 0.0]], "limit": 2},
        scopes=scoped(),
    )
    call = next(c for c in connector._client.calls if c[0] == "search")
    assert call[1]["filter"] == 'topic == "storage"'
    assert call[1]["output_fields"] == ["article_id", "topic", "year"]
    for row in resp.rows:
        # 'title'/'featured' masked; score survives as row mechanics.
        assert set(row) <= {"id", "score", "topic", "year"} | {"article_id"}
        assert "title" not in row and "featured" not in row


async def test_pk_dropped_when_policy_masks_it():
    """Search hits always carry the pk as `id`; when the policy masks the
    pk field the driver strips it before rows leave."""
    connector = make_connector()
    resp = await connector.execute_scoped(
        {"collection": "articles", "op": "search",
         "data": [[1.0, 0.0, 0.0, 0.0]], "limit": 1},
        scopes=scoped(fields=["topic", "year"]),
    )
    assert resp.rows and "id" not in resp.rows[0]
    assert "article_id" not in resp.rows[0]


async def test_get_rewritten_as_query_with_compiled_pk_filter():
    connector = make_connector()
    await connector.execute_scoped(
        {"collection": "articles", "op": "get", "ids": [1, 3]},
        scopes=scoped(),
    )
    call = next(c for c in connector._client.calls if c[0] == "query")
    assert call[1]["filter"] == (
        '(article_id in [1, 3]) and (topic == "storage")'
    )
    # No unscoped get() ever reached the client.
    assert not [c for c in connector._client.calls if c[0] == "get"]


async def test_count_gets_policy_filter():
    connector = make_connector()
    await connector.execute_scoped(
        {"collection": "articles", "op": "count"},
        scopes=scoped(),
    )
    call = next(c for c in connector._client.calls if c[0] == "query")
    assert call[1]["filter"] == 'topic == "storage"'
    assert call[1]["output_fields"] == ["count(*)"]


async def test_vector_output_field_refused():
    connector = make_connector()
    with pytest.raises(ValueError, match="cannot be policy-masked"):
        await connector.execute_scoped(
            {"collection": "articles", "op": "query",
             "output_fields": ["topic", "embedding"]},
            scopes=scoped(),
        )


async def test_star_output_field_refused():
    connector = make_connector()
    with pytest.raises(ValueError, match="cannot be policy-masked"):
        await connector.execute_scoped(
            {"collection": "articles", "op": "query", "output_fields": ["*"]},
            scopes=scoped(),
        )


async def test_write_op_refused_on_scoped_collection():
    connector = make_connector(read_only=False)
    with pytest.raises(ValueError, match="refused on access-policy-scoped"):
        await connector.execute_scoped(
            {"collection": "articles", "op": "delete", "ids": [1]},
            scopes=scoped(),
        )


async def test_unknown_op_raises_before_anything_runs():
    connector = make_connector()
    with pytest.raises(ValueError, match="unknown op"):
        await connector.execute_scoped(
            {"collection": "articles", "op": "explode"},
            scopes=scoped(),
        )


class TestPartitionScope:
    async def test_absent_partitions_forced_to_allow_list(self):
        connector = make_connector()
        await connector.execute_scoped(
            {"collection": "articles", "op": "query"},
            scopes=scoped(partitions=["archive"]),
        )
        call = next(c for c in connector._client.calls if c[0] == "query")
        assert call[1]["partition_names"] == ["archive"]

    async def test_subset_partitions_allowed(self):
        connector = make_connector()
        await connector.execute_scoped(
            {"collection": "articles", "op": "query",
             "partitions": ["archive"]},
            scopes=scoped(partitions=["archive", "_default"]),
        )
        call = next(c for c in connector._client.calls if c[0] == "query")
        assert call[1]["partition_names"] == ["archive"]

    async def test_outside_partition_refused(self):
        connector = make_connector()
        with pytest.raises(ValueError, match="outside the access policy"):
            await connector.execute_scoped(
                {"collection": "articles", "op": "query",
                 "partitions": ["staging"]},
                scopes=scoped(partitions=["archive"]),
            )


async def test_malformed_scope_raises():
    connector = make_connector()
    with pytest.raises(ValueError, match="malformed scope"):
        await connector.execute_scoped(
            {"collection": "articles", "op": "count"},
            scopes={"articles": {"filter": "nope"}},
        )
