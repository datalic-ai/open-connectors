"""Milvus object catalog — the vector-store ``SupportsObjectList`` impl.

Milvus's taxonomy is two levels: within the connection's database there are
**collections**, and inside each collection there are **partitions** (every
collection has at least the default ``_default`` partition). There are no
tables, views, procedures, triggers, or sequences; those categories are
deliberately absent rather than empty.

An unknown category passed to :meth:`list_objects` raises ``ValueError`` rather than returning a misleading empty list. Listing
partitions requires the collection name as the ``namespace`` — partitions
are meaningless without one, so an absent namespace raises too.
"""

from __future__ import annotations

import asyncio
import logging

from datalic_db_core import DbObject, ObjectCategory


logger = logging.getLogger(__name__)


_CATEGORIES: list[ObjectCategory] = [
    ObjectCategory(
        "collections", "Collections", "table",
        has_ddl=False, has_children=True, native_term="COLLECTION",
    ),
    ObjectCategory(
        "partitions", "Partitions", "table",
        has_ddl=False, has_children=False, native_term="PARTITION",
    ),
]

_CATEGORY_KEYS = frozenset(c.key for c in _CATEGORIES)


class MilvusObjectListMixin:
    """Implements ``SupportsObjectList`` for Milvus.

    Relies on the host connector providing ``self._client`` (the
    ``MilvusClient``), exactly like the other connector methods.
    """

    async def list_object_categories(self) -> list[ObjectCategory]:
        return list(_CATEGORIES)

    async def list_objects(
        self, category: str, namespace: str | None = None
    ) -> list[DbObject]:
        if category not in _CATEGORY_KEYS:
            raise ValueError(f"unknown object category: {category}")

        if category == "collections":
            names = sorted(await asyncio.to_thread(self._client.list_collections))
            return [
                DbObject(name, "collections", native_type="COLLECTION")
                for name in names
            ]

        # category == "partitions" — scoped to one collection.
        if not namespace:
            raise ValueError(
                "listing partitions needs the collection name as the "
                "namespace — partitions live inside a collection"
            )
        names = sorted(
            await asyncio.to_thread(self._client.list_partitions, namespace)
        )
        return [
            DbObject(
                name, "partitions", namespace=namespace, native_type="PARTITION",
            )
            for name in names
        ]
