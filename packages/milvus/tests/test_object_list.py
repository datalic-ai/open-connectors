"""Object catalog: collections and partitions, unknown categories raise."""

from __future__ import annotations

import pytest

pytestmark = pytest.mark.asyncio


async def test_categories(connector):
    cats = await connector.list_object_categories()
    assert [c.key for c in cats] == ["collections", "partitions"]


async def test_list_collections(connector):
    objs = await connector.list_objects("collections")
    assert [(o.name, o.category) for o in objs] == [("articles", "collections")]


async def test_list_partitions_scoped_to_collection(connector):
    objs = await connector.list_objects("partitions", namespace="articles")
    assert [(o.name, o.namespace) for o in objs] == [
        ("_default", "articles"), ("archive", "articles"),
    ]


async def test_partitions_without_namespace_raises(connector):
    with pytest.raises(ValueError, match="needs the collection name"):
        await connector.list_objects("partitions")


async def test_unknown_category_raises(connector):
    with pytest.raises(ValueError, match="unknown object category"):
        await connector.list_objects("procedures")
