"""Redis object catalog — the `SupportsObjectList` impl for a key-value store.

Redis is a key-value store with no schema and no relational object types. Its
taxonomy is therefore entirely different from a SQL database's: it has logical
databases (numbered 0..N), the fixed set of value data structures (string,
hash, list, set, sorted set, stream) that any key can hold, and loadable
modules (RediSearch, RedisJSON, …). All native Redis command code lives here,
never in the cross-dialect engine.

The category set is data the UI renders verbatim. An unknown category passed to
:meth:`list_objects` raises ``ValueError`` rather than returning a
misleading empty list.
"""

from __future__ import annotations

import logging

from datalic_db_core import DbObject, ObjectCategory

logger = logging.getLogger(__name__)


# Ordered as the navigator tree should render them. None of these scope to a
# schema — Redis has no schema concept — so the ``namespace`` arg is ignored.
# ``data_structures`` is the one expandable node: a data-structure node's
# children are the keys of that type, browsed separately (not listed here).
_CATEGORIES: list[ObjectCategory] = [
    ObjectCategory("databases", "Logical databases", "folder", has_ddl=False, has_children=False, native_term="DB"),
    ObjectCategory("data_structures", "Data structures", "braces", has_ddl=False, has_children=True, native_term="TYPE"),
    ObjectCategory("modules", "Modules", "puzzle", has_ddl=False, has_children=False, native_term="MODULE"),
]

_CATEGORY_KEYS = frozenset(c.key for c in _CATEGORIES)

# The fixed set of value data structures Redis keys can hold. These ARE Redis's
# object kinds — a static enumeration is correct and complete (any key is
# exactly one of these). ``zset`` is the wire name for a sorted set.
_DATA_STRUCTURE_TYPES: list[str] = ["string", "hash", "list", "set", "zset", "stream"]

# How many logical databases Redis exposes when ``CONFIG GET databases`` is
# blocked or absent. The Redis default is 16 (DB numbers 0..15).
_DEFAULT_DATABASE_COUNT = 16


class RedisObjectListMixin:
    """Implements ``SupportsObjectList`` for Redis.

    Relies on the host connector providing ``self._client`` (a
    ``redis.asyncio`` client), exactly like the other Redis methods. All three
    categories — logical databases, the fixed data-structure types, and loaded
    modules — are read-only introspection (CONFIG GET / static / MODULE LIST).
    """

    async def list_object_categories(self) -> list[ObjectCategory]:
        return list(_CATEGORIES)

    async def list_objects(
        self, category: str, namespace: str | None = None
    ) -> list[DbObject]:
        if category not in _CATEGORY_KEYS:
            raise ValueError(f"unknown object category: {category}")

        if category == "databases":
            return await self._list_databases()

        if category == "data_structures":
            # The six value types any key can hold. Keys themselves are browsed
            # under a data-structure node (its children), not listed here.
            return [
                DbObject(t, "data_structures", native_type=t.upper())
                for t in _DATA_STRUCTURE_TYPES
            ]

        if category == "modules":
            return await self._list_modules()

        # Every key in _CATEGORY_KEYS is handled above; reaching here means a
        # category was added to the list without a branch — fail loudly.
        raise ValueError(f"unhandled object category: {category}")

    async def _list_databases(self) -> list[DbObject]:
        """Logical databases db0..dbN-1.

        ``CONFIG GET databases`` reports the configured count (default 16) and
        includes empty databases — the right answer for a navigator that lets
        the user pick any DB to switch into. ``INFO keyspace`` only lists
        non-empty databases, so it is the fallback when CONFIG GET is blocked
        (e.g. a managed Redis that disables CONFIG): we surface the non-empty
        DBs we can see rather than nothing.
        """
        count = _DEFAULT_DATABASE_COUNT
        try:
            cfg = await self._client.config_get("databases")
            raw = cfg.get("databases") if isinstance(cfg, dict) else None
            if raw is not None:
                count = int(raw)
            return [
                DbObject(f"db{i}", "databases", native_type="DB")
                for i in range(count)
            ]
        except Exception as e:  # noqa: BLE001
            logger.warning(
                "[objects] CONFIG GET databases blocked, falling back to "
                "INFO keyspace (non-empty DBs only): %s",
                e,
                exc_info=True,
            )

        try:
            info = await self._client.info("keyspace")
        except Exception as e:  # noqa: BLE001
            logger.warning(
                "[objects] INFO keyspace failed; assuming the Redis default "
                "of %d logical databases: %s",
                _DEFAULT_DATABASE_COUNT,
                e,
                exc_info=True,
            )
            return [
                DbObject(f"db{i}", "databases", native_type="DB")
                for i in range(_DEFAULT_DATABASE_COUNT)
            ]

        db_keys = sorted(
            (k for k in info if isinstance(k, str) and k.startswith("db")),
            key=lambda k: int(k[2:]) if k[2:].isdigit() else 0,
        )
        return [DbObject(k, "databases", native_type="DB") for k in db_keys]

    async def _list_modules(self) -> list[DbObject]:
        """Loaded Redis modules (RediSearch, RedisJSON, RedisTimeSeries, …).

        ``MODULE LIST`` returns one dict per module with a ``name`` key. Older
        Redis builds (pre-4.0) or hardened deployments lack the command and
        raise; modules genuinely may be absent, so we log the failure
        and return an empty list rather than propagating an error that would
        make the whole navigator tree fail to load.
        """
        try:
            modules = await self._client.module_list()
        except Exception as e:  # noqa: BLE001
            logger.warning(
                "[objects] MODULE LIST failed (older Redis or disabled "
                "command); reporting no modules: %s",
                e,
                exc_info=True,
            )
            return []

        result: list[DbObject] = []
        for m in modules or []:
            name = m.get("name") if isinstance(m, dict) else None
            if not name:
                continue
            ver = m.get("ver") if isinstance(m, dict) else None
            result.append(
                DbObject(
                    name, "modules", native_type="MODULE",
                    meta={"version": ver} if ver is not None else {},
                )
            )
        return result
