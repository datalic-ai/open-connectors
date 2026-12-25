"""Base SQL object-list mixin — shared ``SupportsObjectList`` for SQL drivers.

**This mixin is a deliberate exception to the dialect-placement rule**, exactly
like :class:`~datalic_db_core.sql_column_stats.BaseSQLColumnStatsMixin`. It is NOT a
cross-dialect translator that assumes every SQL database has the same catalog.
It is a *thin ANSI / ``information_schema`` template* that:

1. Defines the protocol shape in Python — the ordered category list, the
   unknown-category guard, and the per-category dispatch — which does
   not vary by dialect.
2. Provides ANSI ``information_schema`` listing handlers for the categories
   that genuinely are standard (schemas, base tables, views, sequences,
   routines, triggers). Every dialect-divergent catalog (Postgres ``pg_*``,
   SQLite ``sqlite_master``, Snowflake ``SHOW``/``ACCOUNT_USAGE``, …) is NOT
   here — those drivers either override a handler or get their own ticket.

How a driver opts in:

- Mix this in (after :class:`BaseSQLColumnStatsMixin`, whose
  ``_execute_stats_query`` / ``_get_schema`` hooks this reuses), set
  :attr:`OBJECT_CATEGORIES` to the dialect's real, ordered taxonomy, and
  override :meth:`_object_handlers` to add/replace the per-category listing
  query for anything the ANSI base can't produce (matviews, indexes, events,
  macros, types, …). A driver whose catalog isn't ``information_schema`` at all
  (SQLite) overrides every handler.

Like the column-stats base, the schema/namespace is a *validated identifier*
inlined as a string literal in the ``WHERE`` clause (validated via
``validate_identifier`` first, which rejects quotes/specials), so the base
needs no per-dialect bind-parameter placeholder.
"""

from __future__ import annotations

from typing import Any, Awaitable, Callable

from datalic_db_core.objects import DbObject, ObjectCategory
from datalic_db_core.result_rows import row_get
from datalic_db_core.security import validate_identifier

# Shared category definitions, reused across SQL dialects so labels/icons stay
# consistent in the navigator tree. A dialect composes its OBJECT_CATEGORIES
# from these plus any it defines itself (events, macros, streams, …).
CAT_SCHEMAS = ObjectCategory("schemas", "Schemas", "folder", has_ddl=False, has_children=True, native_term="SCHEMA")
CAT_TABLES = ObjectCategory("tables", "Tables", "table", has_ddl=True, has_children=True, native_term="BASE TABLE")
CAT_VIEWS = ObjectCategory("views", "Views", "eye", has_ddl=True, has_children=True, native_term="VIEW")
CAT_MATVIEWS = ObjectCategory("matviews", "Materialized views", "layers", has_ddl=True, has_children=True, native_term="MATERIALIZED VIEW")
CAT_SEQUENCES = ObjectCategory("sequences", "Sequences", "hash", has_ddl=True, has_children=False, native_term="SEQUENCE")
CAT_FUNCTIONS = ObjectCategory("functions", "Functions", "function", has_ddl=True, has_children=False, native_term="FUNCTION")
CAT_PROCEDURES = ObjectCategory("procedures", "Procedures", "function", has_ddl=True, has_children=False, native_term="PROCEDURE")
CAT_TRIGGERS = ObjectCategory("triggers", "Triggers", "zap", has_ddl=True, has_children=False, native_term="TRIGGER")
CAT_INDEXES = ObjectCategory("indexes", "Indexes", "list-tree", has_ddl=False, has_children=False, native_term="INDEX")


class BaseSQLObjectListMixin:
    """Shared ``SupportsObjectList`` for SQL drivers that opt in.

    Relies on the same hooks as :class:`BaseSQLColumnStatsMixin`:
    ``_execute_stats_query(query) -> list[dict]`` and ``_get_schema() -> str``.
    Drivers set :attr:`OBJECT_CATEGORIES` and override :meth:`_object_handlers`
    for any non-ANSI category.

    Result rows are read via :func:`~datalic_db_core.result_rows.row_get`
    (case-insensitive), because drivers return catalog column names in
    inconsistent case (lowercase on Postgres/DuckDB, UPPERCASE on
    MySQL/Oracle/Snowflake). A driver that overrides a handler MUST do the same
    — index result columns with ``row_get(r, "col")``, never ``r["col"]`` — or a
    server's casing will ``KeyError`` the navigator into showing nothing.
    """

    #: Ordered taxonomy this dialect exposes — the navigator renders it
    #: verbatim. Override per driver; the default is the ANSI-common subset.
    OBJECT_CATEGORIES: list[ObjectCategory] = [CAT_SCHEMAS, CAT_TABLES, CAT_VIEWS, CAT_SEQUENCES]

    # --- hooks supplied by the connector / BaseSQLColumnStatsMixin ---
    async def _execute_stats_query(self, query: str, params: list | None = None) -> list[dict[str, Any]]:
        raise NotImplementedError("Connector must implement _execute_stats_query")

    def _get_schema(self) -> str:
        return getattr(self, "_schema", "")

    # --- SupportsObjectList ---
    async def list_object_categories(self) -> list[ObjectCategory]:
        return list(self.OBJECT_CATEGORIES)

    def _object_handlers(self) -> dict[str, Callable[[str], Awaitable[list[DbObject]]]]:
        """Map category key → async handler(schema). Override to add/replace.

        Only the genuinely-ANSI categories are wired here. A driver that
        declares matviews/indexes/etc. in :attr:`OBJECT_CATEGORIES` must add a
        handler for them (typically ``{**super()._object_handlers(), ...}``),
        or :meth:`list_objects` raises rather than returning a misleading empty
        list.
        """
        return {
            "schemas": self._list_schemas,
            "tables": self._list_tables,
            "views": self._list_views,
            "sequences": self._list_sequences,
            "functions": self._list_functions,
            "procedures": self._list_procedures,
            "triggers": self._list_triggers,
        }

    async def list_objects(self, category: str, namespace: str | None = None) -> list[DbObject]:
        if category not in {c.key for c in self.OBJECT_CATEGORIES}:
            raise ValueError(f"unknown object category: {category}")
        handler = self._object_handlers().get(category)
        if handler is None:
            # Declared in OBJECT_CATEGORIES but no listing handler — a driver
            # added a category without wiring it. Fail loudly.
            raise ValueError(f"unhandled object category: {category}")
        schema = namespace or self._get_schema()
        if schema:
            validate_identifier(schema, "schema name")
        return await handler(schema)

    # --- ANSI information_schema listing handlers ---
    # Columns are read via row_get (case-insensitive): the same query returns
    # lowercase keys on Postgres/DuckDB and UPPERCASE on MySQL/Snowflake, so a
    # hardcoded-case index would KeyError on half the SQL family.
    async def _list_schemas(self, schema: str) -> list[DbObject]:
        rows = await self._execute_stats_query(
            "SELECT schema_name FROM information_schema.schemata ORDER BY schema_name"
        )
        return [
            DbObject(row_get(r, "schema_name"), "schemas", native_type="SCHEMA")
            for r in rows
            if str(row_get(r, "schema_name")) != "information_schema"
        ]

    async def _list_tables(self, schema: str) -> list[DbObject]:
        rows = await self._execute_stats_query(
            "SELECT table_name FROM information_schema.tables "
            f"WHERE table_schema = '{schema}' AND table_type = 'BASE TABLE' "
            "ORDER BY table_name"
        )
        return [DbObject(row_get(r, "table_name"), "tables", namespace=schema, native_type="BASE TABLE") for r in rows]

    async def _list_views(self, schema: str) -> list[DbObject]:
        rows = await self._execute_stats_query(
            "SELECT table_name FROM information_schema.views "
            f"WHERE table_schema = '{schema}' ORDER BY table_name"
        )
        return [DbObject(row_get(r, "table_name"), "views", namespace=schema, native_type="VIEW") for r in rows]

    async def _list_sequences(self, schema: str) -> list[DbObject]:
        rows = await self._execute_stats_query(
            "SELECT sequence_name FROM information_schema.sequences "
            f"WHERE sequence_schema = '{schema}' ORDER BY sequence_name"
        )
        return [DbObject(row_get(r, "sequence_name"), "sequences", namespace=schema, native_type="SEQUENCE") for r in rows]

    async def _list_functions(self, schema: str) -> list[DbObject]:
        rows = await self._execute_stats_query(
            "SELECT routine_name FROM information_schema.routines "
            f"WHERE routine_schema = '{schema}' AND routine_type = 'FUNCTION' "
            "ORDER BY routine_name"
        )
        return [DbObject(row_get(r, "routine_name"), "functions", namespace=schema, native_type="FUNCTION") for r in rows]

    async def _list_procedures(self, schema: str) -> list[DbObject]:
        rows = await self._execute_stats_query(
            "SELECT routine_name FROM information_schema.routines "
            f"WHERE routine_schema = '{schema}' AND routine_type = 'PROCEDURE' "
            "ORDER BY routine_name"
        )
        return [DbObject(row_get(r, "routine_name"), "procedures", namespace=schema, native_type="PROCEDURE") for r in rows]

    async def _list_triggers(self, schema: str) -> list[DbObject]:
        rows = await self._execute_stats_query(
            "SELECT DISTINCT trigger_name, event_object_table FROM information_schema.triggers "
            f"WHERE trigger_schema = '{schema}' ORDER BY trigger_name"
        )
        return [
            DbObject(
                row_get(r, "trigger_name"), "triggers", namespace=schema, native_type="TRIGGER",
                meta={"table": tbl} if (tbl := row_get(r, "event_object_table", default=None)) else {},
            )
            for r in rows
        ]
