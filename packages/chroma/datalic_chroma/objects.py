"""Chroma object catalog — the vector-store ``SupportsObjectList`` impl.

Chroma's taxonomy is minimal: within the connection's tenant/database there
are only **collections** (each holding records of id + embedding + metadata
+ document). There are no tables, views, procedures, triggers, or sequences;
those categories are deliberately absent rather than empty. Collections are
flat — no logical schema scope — so the ``namespace`` argument is ignored.

An unknown category passed to :meth:`list_objects` raises ``ValueError`` rather than returning a misleading empty list.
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
]

_CATEGORY_KEYS = frozenset(c.key for c in _CATEGORIES)


class ChromaObjectListMixin:
    """Implements ``SupportsObjectList`` for Chroma.

    Relies on the host connector providing ``self._client`` (the chromadb
    client), exactly like the other connector methods.
    """

    async def list_object_categories(self) -> list[ObjectCategory]:
        return list(_CATEGORIES)

    async def list_objects(
        self, category: str, namespace: str | None = None
    ) -> list[DbObject]:
        # ``namespace`` is intentionally ignored — Chroma collections are
        # flat within the connection's tenant/database.
        if category not in _CATEGORY_KEYS:
            raise ValueError(f"unknown object category: {category}")

        items = await asyncio.to_thread(self._client.list_collections)
        names = sorted(
            item if isinstance(item, str) else item.name for item in items
        )
        return [
            DbObject(name, "collections", native_type="COLLECTION")
            for name in names
        ]
