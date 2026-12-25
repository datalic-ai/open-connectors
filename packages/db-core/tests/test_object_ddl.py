"""Tests for the object-DDL protocol (SupportsObjectDDL)."""

import pytest

from datalic_db_core import SupportsObjectDDL, SupportsObjectList


class _MockObjectDDL:
    async def get_object_ddl(self, name, category, namespace=None):
        if category == "views":
            return f"CREATE VIEW {name} AS SELECT 1;"
        raise ValueError(f"no DDL for object category: {category}")


class _OnlyListsObjects:
    """Implements the catalog but not object DDL — gates must be independent."""

    async def list_object_categories(self):
        return []

    async def list_objects(self, category, namespace=None):
        return []


def test_isinstance_gate_recognizes_implementer():
    assert isinstance(_MockObjectDDL(), SupportsObjectDDL)


def test_object_list_is_not_object_ddl():
    lister = _OnlyListsObjects()
    assert isinstance(lister, SupportsObjectList)
    assert not isinstance(lister, SupportsObjectDDL)


@pytest.mark.asyncio
async def test_returns_ddl_for_known_category():
    ddl = await _MockObjectDDL().get_object_ddl("v_active", "views")
    assert ddl.startswith("CREATE VIEW v_active")


@pytest.mark.asyncio
async def test_unrenderable_category_raises():
    with pytest.raises(ValueError, match="no DDL for object category: roles"):
        await _MockObjectDDL().get_object_ddl("admin", "roles")
