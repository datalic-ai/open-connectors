"""Write ops are refused under read-only mode (the default) and work only
on a connection that explicitly opted out."""

from __future__ import annotations

import pytest

from datalic_db_core.read_only import ReadOnlyViolationError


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


