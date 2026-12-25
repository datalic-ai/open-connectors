"""MySQL object catalog — ``SupportsObjectList`` via the shared ANSI base.

Declares MySQL's real object taxonomy (databases, tables, views, stored
procedures, functions, triggers, indexes, events) and lists the objects in
each. MySQL's ``information_schema`` covers tables/views/routines/triggers, so
those reuse :class:`BaseSQLObjectListMixin`'s ANSI handlers verbatim; the
dialect-specific categories (databases, indexes, events) get handlers here.

All dialect SQL lives here, never in the cross-dialect engine. MySQL has
no notion of schemas-within-a-database — its "schema" is the database itself, so
the top-level navigation category is *databases* (``information_schema.schemata``)
and every schema-scoped query uses the connection's database as the schema. An
unknown category passed to :meth:`list_objects` raises ``ValueError``
rather than returning a misleading empty list.
"""

from __future__ import annotations

from typing import Any, Awaitable, Callable

from datalic_db_core import (
    BaseSQLObjectListMixin,
    CAT_FUNCTIONS,
    CAT_PROCEDURES,
    CAT_TABLES,
    CAT_TRIGGERS,
    CAT_VIEWS,
    DbObject,
    ObjectCategory,
    rank_object_matches,
)
from datalic_db_core.security import validate_identifier

# Server-internal databases the navigator should not surface as user objects.
_SYSTEM_DATABASES = frozenset(
    {"information_schema", "mysql", "performance_schema", "sys"}
)

# MySQL's top-level container is the database, not an ANSI schema; its catalog
# (databases / indexes / events) diverges from the ANSI base, so those three
# categories define their own ObjectCategory + handler here.
_CAT_DATABASES = ObjectCategory(
    "databases", "Databases", "folder",
    has_ddl=False, has_children=True, native_term="DATABASE",
)
_CAT_INDEXES = ObjectCategory(
    "indexes", "Indexes", "list-tree",
    has_ddl=False, has_children=False, native_term="INDEX",
)
_CAT_EVENTS = ObjectCategory(
    "events", "Events", "zap",
    has_ddl=False, has_children=False, native_term="EVENT",
)


class MySQLObjectListMixin(BaseSQLObjectListMixin):
    """Implements ``SupportsObjectList`` for MySQL.

    Reuses the ANSI ``information_schema`` handlers for tables, views,
    procedures, functions, and triggers (MySQL's ``information_schema`` supports
    all of them), and adds MySQL-only databases/indexes/events handlers. Relies
    on the host connector's ``_execute_stats_query`` and ``_get_schema`` (which
    returns the connection's database) like the sibling stats mixins.
    """

    # Ordered as the navigator tree renders them. No sequences and no
    # materialized views — MySQL has neither.
    OBJECT_CATEGORIES: list[ObjectCategory] = [
        _CAT_DATABASES,
        CAT_TABLES,
        CAT_VIEWS,
        CAT_PROCEDURES,
        CAT_FUNCTIONS,
        CAT_TRIGGERS,
        _CAT_INDEXES,
        _CAT_EVENTS,
    ]

    def _object_handlers(self) -> dict[str, Callable[[str], Awaitable[list[DbObject]]]]:
        return {
            **super()._object_handlers(),
            "databases": self._list_databases,
            "indexes": self._list_indexes,
            "events": self._list_events,
        }

    async def _list_databases(self, schema: str) -> list[DbObject]:
        rows = await self._execute_stats_query(
            "SELECT schema_name FROM information_schema.schemata "
            "ORDER BY schema_name"
        )
        return [
            DbObject(r["schema_name"], "databases", native_type="DATABASE")
            for r in rows
            if str(r["schema_name"]) not in _SYSTEM_DATABASES
        ]

    async def _list_indexes(self, schema: str) -> list[DbObject]:
        rows = await self._execute_stats_query(
            "SELECT DISTINCT index_name, table_name FROM information_schema.statistics "
            f"WHERE table_schema = '{schema}' ORDER BY index_name"
        )
        return [
            DbObject(
                r["index_name"], "indexes", namespace=schema, native_type="INDEX",
                meta={"table": r["table_name"]} if r.get("table_name") else {},
            )
            for r in rows
        ]

    async def _list_events(self, schema: str) -> list[DbObject]:
        rows = await self._execute_stats_query(
            "SELECT event_name FROM information_schema.events "
            f"WHERE event_schema = '{schema}' ORDER BY event_name"
        )
        return [
            DbObject(r["event_name"], "events", namespace=schema, native_type="EVENT")
            for r in rows
        ]


# Categories whose CREATE/definition text get_object_ddl can render. Matches the
# ObjectCategory.has_ddl=True entries MySQLObjectListMixin declares (tables,
# views, procedures, functions, triggers). The MySQL-only categories
# (databases, indexes, events) have has_ddl=False — passing one raises
# ValueError before any query.
_DDL_CATEGORIES = frozenset(
    {"tables", "views", "procedures", "functions", "triggers"}
)


def _create_statement_from_row(row: dict[str, Any]) -> str | None:
    """Pull the CREATE text out of a SHOW CREATE … row, robustly.

    MySQL's SHOW CREATE statements put the definition in a differently-named
    column per object kind — ``Create View`` / ``Create Procedure`` /
    ``Create Function`` / ``SQL Original Statement`` (triggers) — and the
    casing of the other columns varies by server version. Rather than hardcode
    one column name per kind (which broke silently when MySQL renamed the
    trigger column), find the first column whose name contains "create" or is
    the trigger's "SQL Original Statement", case-insensitively.
    """
    for key, value in row.items():
        low = key.lower()
        if "create" in low or low == "sql original statement":
            if value is not None:
                return str(value)
    return None


class MySQLObjectDDLMixin:
    """Implements ``SupportsObjectDDL`` for MySQL.

    Uses MySQL's native ``SHOW CREATE …`` statements so the rendered text is
    exactly what the server itself would emit. Tables delegate to the existing
    ``get_ddl`` (``SHOW CREATE TABLE``); views/procedures/functions/triggers use
    their own ``SHOW CREATE`` variant. All dialect SQL stays here.
    Relies on the host connector's ``_execute_stats_query`` (aiomysql DictCursor,
    dict rows), ``_get_schema`` (the connection's database), and ``get_ddl``,
    like the sibling mixins.
    """

    async def get_object_ddl(
        self, name: str, category: str, namespace: str | None = None
    ) -> str:
        if category not in _DDL_CATEGORIES:
            raise ValueError(f"no DDL for object category: {category}")

        schema = namespace or self._get_schema()
        validate_identifier(name, "object name")
        if schema:
            validate_identifier(schema, "schema name")

        if category == "tables":
            return await self.get_ddl(name, schema)

        qualified = f"`{schema}`.`{name}`" if schema else f"`{name}`"
        verb = {
            "views": "VIEW",
            "procedures": "PROCEDURE",
            "functions": "FUNCTION",
            "triggers": "TRIGGER",
        }[category]
        rows = await self._execute_stats_query(f"SHOW CREATE {verb} {qualified}")
        if not rows:
            raise ValueError(f"{category[:-1]} not found: {schema}.{name}")
        ddl = _create_statement_from_row(rows[0])
        if ddl is None:
            raise ValueError(f"{category[:-1]} not found: {schema}.{name}")
        return ddl


# Per-source cap before ranking — bounds the catalog scan on a large database so
# one source can't crowd out the others or blow up the response. The final
# rank_object_matches result is trimmed to the caller's limit.
_SEARCH_SCAN_CAP = 200

# Server-internal databases the search ignores — same set the navigator hides.
_SEARCH_SKIP_SCHEMAS = _SYSTEM_DATABASES


class MySQLObjectSearchMixin:
    """Implements ``SupportsObjectSearch`` for MySQL.

    Scans ``information_schema`` for tables, views, columns, routines
    (functions/procedures), and triggers whose name matches (case-insensitive
    substring via ``LIKE``), scoped to the connection's database (system
    schemas excluded), then defers ranking to the shared dialect-agnostic
    ``rank_object_matches``. The scan SQL is the dialect-specific part and stays
    here; the ranking is identical across dialects. Relies on the
    host connector's ``_execute_stats_query`` and ``_get_schema`` like the
    sibling mixins.
    """

    async def search_objects(self, query: str, limit: int = 50) -> list[DbObject]:
        schema = self._get_schema()
        if schema:
            validate_identifier(schema, "schema name")
        pattern = f"%{query}%"
        scope = f"= '{schema}'" if schema else "NOT IN ('information_schema', 'mysql', 'performance_schema', 'sys')"

        tables = await self._execute_stats_query(
            "SELECT table_name, table_schema, table_type FROM information_schema.tables "
            f"WHERE table_schema {scope} AND table_name LIKE %s "
            f"ORDER BY table_name LIMIT {_SEARCH_SCAN_CAP}",
            [pattern],
        )
        columns = await self._execute_stats_query(
            "SELECT column_name, table_schema, table_name FROM information_schema.columns "
            f"WHERE table_schema {scope} AND column_name LIKE %s "
            f"ORDER BY column_name LIMIT {_SEARCH_SCAN_CAP}",
            [pattern],
        )
        routines = await self._execute_stats_query(
            "SELECT routine_name, routine_schema, routine_type FROM information_schema.routines "
            f"WHERE routine_schema {scope} AND routine_name LIKE %s "
            f"ORDER BY routine_name LIMIT {_SEARCH_SCAN_CAP}",
            [pattern],
        )
        triggers = await self._execute_stats_query(
            "SELECT trigger_name, trigger_schema, event_object_table "
            "FROM information_schema.triggers "
            f"WHERE trigger_schema {scope} AND trigger_name LIKE %s "
            f"ORDER BY trigger_name LIMIT {_SEARCH_SCAN_CAP}",
            [pattern],
        )

        hits: list[DbObject] = []
        for r in tables:
            cat = "views" if str(r["table_type"]).upper() == "VIEW" else "tables"
            hits.append(DbObject(
                r["table_name"], cat, namespace=r["table_schema"],
                native_type=str(r["table_type"]),
            ))
        for r in columns:
            hits.append(DbObject(
                r["column_name"], "columns", namespace=r["table_schema"],
                native_type="COLUMN", meta={"table": r["table_name"]},
            ))
        for r in routines:
            cat = "functions" if str(r["routine_type"]).upper() == "FUNCTION" else "procedures"
            hits.append(DbObject(
                r["routine_name"], cat, namespace=r["routine_schema"],
                native_type=cat[:-1].upper(),
            ))
        for r in triggers:
            hits.append(DbObject(
                r["trigger_name"], "triggers", namespace=r["trigger_schema"],
                native_type="TRIGGER",
                meta={"table": r["event_object_table"]} if r.get("event_object_table") else {},
            ))

        return rank_object_matches(query, hits)[:limit]
