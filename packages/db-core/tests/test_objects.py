"""Tests for the generic object-catalog protocol (SupportsObjectList)."""

import pytest

from datalic_db_core import DbObject, ObjectCategory, SupportsObjectList


class _MockObjectLister:
    """A connector that exposes a tiny, non-relational category set —
    proving the protocol carries whatever taxonomy the dialect declares."""

    async def list_object_categories(self):
        return [
            ObjectCategory("collections", "Collections", "braces",
                           has_ddl=False, has_children=True, native_term="COLLECTION"),
            ObjectCategory("indices", "Indices", "search",
                           has_ddl=False, has_children=False, native_term="INDEX"),
        ]

    async def list_objects(self, category, namespace=None):
        if category == "collections":
            return [DbObject("orders", "collections", namespace="shop", native_type="COLLECTION")]
        if category == "indices":
            return [DbObject("orders_ts", "indices", namespace="shop")]
        raise ValueError(f"unknown object category: {category}")


class _NotAnObjectLister:
    async def list_tables(self, schema=None):
        return []


def test_isinstance_gate_recognizes_implementer():
    assert isinstance(_MockObjectLister(), SupportsObjectList)


def test_isinstance_gate_excludes_non_implementer():
    assert not isinstance(_NotAnObjectLister(), SupportsObjectList)


@pytest.mark.asyncio
async def test_categories_are_dialect_declared():
    cats = await _MockObjectLister().list_object_categories()
    assert [c.key for c in cats] == ["collections", "indices"]
    assert cats[0].label == "Collections"
    assert cats[1].has_children is False


@pytest.mark.asyncio
async def test_list_objects_returns_typed_objects():
    objs = await _MockObjectLister().list_objects("collections", namespace="shop")
    assert objs[0].name == "orders"
    assert objs[0].category == "collections"
    assert objs[0].namespace == "shop"


@pytest.mark.asyncio
async def test_unknown_category_raises():
    with pytest.raises(ValueError, match="unknown object category: bogus"):
        await _MockObjectLister().list_objects("bogus")


def test_dbobject_meta_defaults_to_empty_dict():
    a, b = DbObject("x", "tables"), DbObject("y", "tables")
    a.meta["rows"] = 1
    assert b.meta == {}  # frozen dataclass, but each instance gets its own dict
