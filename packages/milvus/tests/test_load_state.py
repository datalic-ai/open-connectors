"""An unloaded collection cannot be queried — every read op raises the
documented 'collection not loaded' error, and the connector never
auto-loads."""

from __future__ import annotations

import pytest

from tests.conftest import make_articles, make_connector

pytestmark = pytest.mark.asyncio


@pytest.fixture
def unloaded_connector():
    return make_connector([make_articles(load_state="NotLoad")])


@pytest.mark.parametrize("op_dict", [
    {"op": "search", "data": [[1.0, 0.0, 0.0, 0.0]]},
    {"op": "query", "limit": 5},
    {"op": "get", "ids": [1]},
    {"op": "count"},
])
async def test_read_on_unloaded_collection_raises(unloaded_connector, op_dict):
    with pytest.raises(ValueError, match="collection not loaded"):
        await unloaded_connector.execute({"collection": "articles", **op_dict})
    # No read reached the client, and nothing tried to load the collection.
    ops = [c[0] for c in unloaded_connector._client.calls]
    assert "search" not in ops and "query" not in ops and "get" not in ops
    assert "load_collection" not in ops


async def test_error_reports_the_actual_state(unloaded_connector):
    with pytest.raises(ValueError, match="load state: NotLoad"):
        await unloaded_connector.execute({"collection": "articles", "op": "count"})


async def test_describe_table_reports_load_state(unloaded_connector):
    schema = await unloaded_connector.describe_table("articles")
    assert schema.load_state == "NotLoad"
