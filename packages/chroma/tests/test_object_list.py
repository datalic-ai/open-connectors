"""Object catalog — Chroma's taxonomy is collections, nothing else.

An unknown category raises rather than returning a misleading empty list.
"""

from __future__ import annotations

import asyncio

import pytest


def _run(coro):
    return asyncio.run(coro)


def test_categories_are_collections_only(connector):
    categories = _run(connector.list_object_categories())
    assert [c.key for c in categories] == ["collections"]
    assert categories[0].native_term == "COLLECTION"
    assert categories[0].has_children is True


def test_list_objects_returns_collections(connector):
    objects = _run(connector.list_objects("collections"))
    assert [(o.name, o.category, o.native_type) for o in objects] == [
        ("articles", "collections", "COLLECTION")
    ]


def test_unknown_category_raises(connector):
    with pytest.raises(ValueError, match="unknown object category"):
        _run(connector.list_objects("tables"))
