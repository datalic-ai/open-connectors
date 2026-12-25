"""SQLite object catalog — `SupportsObjectList` over ``sqlite_master``.

SQLite has no ``information_schema``, no schemas, and no procedures /
functions / sequences / roles. Its entire catalog is the per-database
``sqlite_master`` table (rows typed ``table`` / ``view`` / ``index`` /
``trigger`` with ``name``, ``tbl_name``, ``sql``). So the four categories
this dialect exposes — tables, views, indexes, triggers — are exactly those
``type`` values.

We mix in :class:`BaseSQLObjectListMixin` only for the dispatch skeleton (the
ordered category set, the unknown-category guard) and override
*every* listing handler — none of the inherited ANSI ``information_schema``
queries apply to SQLite. All dialect SQL lives here, never in the
cross-dialect engine.

Internal objects (``sqlite_*`` — autoindexes, the sequence bookkeeping table,
etc.) are filtered out so the navigator shows only user-defined objects, the
same filter ``list_tables`` / ``introspect_scope`` already apply.
"""

from __future__ import annotations

from typing import Any, Awaitable, Callable

from datalic_db_core import (
    BaseSQLObjectListMixin,
    CAT_INDEXES,
    CAT_TABLES,
    CAT_TRIGGERS,
    CAT_VIEWS,
    DbObject,
    rank_object_matches,
)
from datalic_db_core.security import quote_identifier, validate_identifier


class SQLiteObjectListMixin(BaseSQLObjectListMixin):
    """Implements ``SupportsObjectList`` for SQLite via ``sqlite_master``.

    Relies on the host connector providing ``self._conn`` (aiosqlite), exactly
    like the connector's other read methods.
    """

    #: SQLite's real taxonomy — no schemas / procedures / functions /
    #: sequences / roles. The navigator renders these four verbatim.
    OBJECT_CATEGORIES = [CAT_TABLES, CAT_VIEWS, CAT_INDEXES, CAT_TRIGGERS]

    def _get_schema(self) -> str:
        # SQLite has no schema concept; the base only validates the schema
        # arg when it's truthy, so an empty string skips that path cleanly.
        # In practice the connector's own _get_schema (returning SQLite's
        # implicit "main", load-bearing for column stats) wins the MRO — both
        # are fine here because every listing handler ignores the schema arg.
        return ""

    def _object_handlers(
        self,
    ) -> dict[str, Callable[[str], Awaitable[list[DbObject]]]]:
        # Every handler is custom — none of the inherited ANSI
        # information_schema handlers work against SQLite's sqlite_master.
        return {
            "tables": self._list_sqlite_tables,
            "views": self._list_sqlite_views,
            "indexes": self._list_sqlite_indexes,
            "triggers": self._list_sqlite_triggers,
        }

    async def _query(self, sql: str) -> list[Any]:
        """Run a catalog query via the connector's aiosqlite connection."""
        if getattr(self, "_conn", None) is None:
            await self.connect()
        async with self._conn.execute(sql) as cur:
            return await cur.fetchall()

    async def _list_sqlite_tables(self, schema: str) -> list[DbObject]:
        rows = await self._query(
            "SELECT name FROM sqlite_master "
            "WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name"
        )
        return [DbObject(r["name"], "tables", native_type="table") for r in rows]

    async def _list_sqlite_views(self, schema: str) -> list[DbObject]:
        rows = await self._query(
            "SELECT name FROM sqlite_master "
            "WHERE type='view' AND name NOT LIKE 'sqlite_%' ORDER BY name"
        )
        return [DbObject(r["name"], "views", native_type="view") for r in rows]

    async def _list_sqlite_indexes(self, schema: str) -> list[DbObject]:
        rows = await self._query(
            "SELECT name, tbl_name FROM sqlite_master "
            "WHERE type='index' AND name NOT LIKE 'sqlite_%' ORDER BY name"
        )
        return [
            DbObject(
                r["name"], "indexes", native_type="index",
                meta={"table": r["tbl_name"]},
            )
            for r in rows
        ]

    async def _list_sqlite_triggers(self, schema: str) -> list[DbObject]:
        rows = await self._query(
            "SELECT name, tbl_name FROM sqlite_master "
            "WHERE type='trigger' AND name NOT LIKE 'sqlite_%' ORDER BY name"
        )
        return [
            DbObject(
                r["name"], "triggers", native_type="trigger",
                meta={"table": r["tbl_name"]},
            )
            for r in rows
        ]


# Category → sqlite_master `type` value for the four object kinds that store a
# CREATE statement in sqlite_master.sql. Only the categories whose shared
# ObjectCategory carries has_ddl=True are exposed: tables, views, triggers all
# have has_ddl=True; CAT_INDEXES has has_ddl=False, so indexes are intentionally
# excluded here even though SQLite physically stores their CREATE INDEX text —
# the navigator only offers a DDL action where the category flag advertises one.
_DDL_CATEGORY_TYPE = {
    "tables": "table",
    "views": "view",
    "triggers": "trigger",
}


class SQLiteObjectDDLMixin:
    """Implements ``SupportsObjectDDL`` for SQLite.

    SQLite keeps the verbatim CREATE statement for every table / view / index /
    trigger in the ``sql`` column of ``sqlite_master``, so the DDL is a single
    lookup keyed by name + type — no per-dialect composition (unlike Postgres,
    which reconstructs from ``pg_get_*def``). All dialect SQL stays here.
    Relies on the host connector's ``self._conn`` (aiosqlite), like the sibling
    mixins.
    """

    async def get_object_ddl(
        self, name: str, category: str, namespace: str | None = None
    ) -> str:
        if category not in _DDL_CATEGORY_TYPE:
            raise ValueError(f"no DDL for object category: {category}")
        validate_identifier(name, "object name")

        sqlite_type = _DDL_CATEGORY_TYPE[category]
        if getattr(self, "_conn", None) is None:
            await self.connect()
        async with self._conn.execute(
            "SELECT sql FROM sqlite_master WHERE name = ? AND type = ?",
            (name, sqlite_type),
        ) as cur:
            row = await cur.fetchone()

        # Missing object, or an auto-created object whose sql is NULL (e.g. an
        # implicit autoindex): no DDL to return — fail loudly rather than hand
        # back an empty string the navigator would render as a blank panel.
        ddl = row["sql"] if row is not None else None
        if not ddl:
            raise ValueError(f"{category[:-1]} not found: {name}")
        return ddl


# Per-source cap before ranking — bounds the catalog scan on a large database so
# one source (names vs columns) can't crowd out the other or blow up the
# response. The final rank_object_matches result is trimmed to the caller's
# limit. SQLite has no server-side ILIKE; LIKE is case-insensitive for ASCII,
# which matches the navigator's expectations for identifier search.
_SEARCH_SCAN_CAP = 200


class SQLiteObjectSearchMixin:
    """Implements ``SupportsObjectSearch`` for SQLite.

    Two scans, both over the per-database catalog: (1) ``sqlite_master`` for
    tables / views / indexes / triggers whose *name* matches, and (2) the
    columns of each user table (via ``PRAGMA table_info``) whose name matches.
    SQLite exposes no columns catalog, so the column scan walks the tables and
    filters in Python — bounded by ``_SEARCH_SCAN_CAP`` so a wide database can't
    blow up the response. Ranking is the shared dialect-agnostic
    ``rank_object_matches``.
    Relies on the host connector's ``self._conn`` (aiosqlite).
    """

    async def search_objects(self, query: str, limit: int = 50) -> list[DbObject]:
        pattern = f"%{query}%"
        q_lower = query.lower()
        if getattr(self, "_conn", None) is None:
            await self.connect()

        # 1) Name matches across the four object kinds in sqlite_master.
        async with self._conn.execute(
            "SELECT type, name, tbl_name FROM sqlite_master "
            "WHERE name NOT LIKE 'sqlite_%' AND name LIKE ? "
            "ORDER BY name LIMIT ?",
            (pattern, _SEARCH_SCAN_CAP),
        ) as cur:
            master_rows = await cur.fetchall()

        # 2) Column matches: list user tables, then their columns. PRAGMA
        # table_info isn't bind-parameterizable, so the table name is quoted via
        # the SQL-family identifier quoter after passing through the catalog.
        async with self._conn.execute(
            "SELECT name FROM sqlite_master "
            "WHERE type = 'table' AND name NOT LIKE 'sqlite_%' "
            "ORDER BY name LIMIT ?",
            (_SEARCH_SCAN_CAP,),
        ) as cur:
            table_rows = await cur.fetchall()

        hits: list[DbObject] = []

        # sqlite_master types map 1:1 onto the navigator category keys for these
        # four kinds; an unexpected type is skipped rather than mis-categorized.
        _type_to_category = {
            "table": "tables",
            "view": "views",
            "index": "indexes",
            "trigger": "triggers",
        }
        for r in master_rows:
            category = _type_to_category.get(r["type"])
            if category is None:
                continue
            meta = {}
            # Indexes/triggers hang off a table — carry it so the UI can show
            # "idx_x on orders", matching the object-list meta shape.
            if category in ("indexes", "triggers"):
                meta = {"table": r["tbl_name"]}
            hits.append(
                DbObject(r["name"], category, native_type=r["type"], meta=meta)
            )

        column_budget = _SEARCH_SCAN_CAP
        for tr in table_rows:
            if column_budget <= 0:
                break
            table_name = tr["name"]
            async with self._conn.execute(
                f"PRAGMA table_info({quote_identifier(table_name)})"
            ) as cur:
                col_rows = await cur.fetchall()
            for cr in col_rows:
                if column_budget <= 0:
                    break
                col_name = cr["name"]
                if q_lower in col_name.lower():
                    hits.append(
                        DbObject(
                            col_name, "columns", native_type="column",
                            meta={"table": table_name},
                        )
                    )
                    column_budget -= 1

        return rank_object_matches(query, hits)[:limit]
