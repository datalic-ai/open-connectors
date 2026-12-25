"""Write ops are refused under read-only mode (the default) and work only
on a connection that explicitly opted out."""

from __future__ import annotations

import pytest

from datalic_db_core.read_only import ReadOnlyViolationError

from tests.conftest import make_connector

pytestmark = pytest.mark.asyncio


@pytest.mark.parametrize("op", ["insert", "upsert", "delete"])
async def test_write_ops_refused_by_default(connector, op):
    with pytest.raises(ReadOnlyViolationError):
        await connector.execute({
            "collection": "articles", "op": op,
            "data": [{"article_id": 9}], "ids": [1],
        })
    # The refusal happens before any client call is attempted.
    assert not [c for c in connector._client.calls if c[0] == op]


async def test_insert_allowed_when_writable():
    connector = make_connector(read_only=False)
    resp = await connector.execute({
        "collection": "articles", "op": "insert",
        "data": [{
            "article_id": 9, "title": "t", "topic": "storage",
            "year": 2026, "featured": False,
            "embedding": [0.0, 0.0, 0.0, 1.0],
        }],
    })
    assert resp.rows == [{"op": "insert", "count": 1}]


async def test_delete_allowed_when_writable():
    connector = make_connector(read_only=False)
    resp = await connector.execute({
        "collection": "articles", "op": "delete", "ids": [1],
    })
    assert resp.rows == [{"op": "delete", "delete_count": 1}]


async def test_unfiltered_delete_refused_even_when_writable():
    connector = make_connector(read_only=False)
    with pytest.raises(ValueError, match="unfiltered is refused"):
        await connector.execute({"collection": "articles", "op": "delete"})
