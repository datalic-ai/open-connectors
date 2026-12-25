"""Redshift object catalog — `SupportsObjectList` via the shared ANSI base.

Redshift is PostgreSQL-wire-compatible and ships ``information_schema``, so the
shared :class:`BaseSQLObjectListMixin` ANSI handlers (schemas, tables, views)
work verbatim. This module declares Redshift's real object taxonomy and adds
the dialect-divergent catalogs that ANSI ``information_schema`` can't produce:

- **Materialized views** — Redshift has no ``pg_matviews``; matviews live in the
  ``STV_MV_INFO`` system view (columns ``schema`` / ``name``). The internal
  backing table a matview creates (``mv_tbl__<name>__N``) is what shows up in
  ``information_schema.tables`` under a mangled name, so the base tables/views
  handlers never double-list the real matview name — no exclusion needed.
- **Functions / procedures** — Redshift populates
  ``information_schema.routines.routine_type`` unreliably (UDFs and stored
  procedures often come back with a NULL/blank type), so the inherited ANSI
  routines handler would silently drop them. We override both to read
  ``pg_proc``/``pg_namespace`` keyed on ``prokind`` ('f' / 'p'), the same
  catalog the Postgres reference connector uses (Redshift is Postgres-derived).

All dialect SQL lives here, never in the cross-dialect engine. An
unknown category raises ``ValueError`` via the shared base's dispatch.
External (Spectrum) schemas/tables are intentionally out of scope for now.
"""

from __future__ import annotations

from typing import Awaitable, Callable

from datalic_db_core import (
    BaseSQLObjectListMixin,
    CAT_FUNCTIONS,
    CAT_MATVIEWS,
    CAT_PROCEDURES,
    CAT_SCHEMAS,
    CAT_TABLES,
    CAT_VIEWS,
    DbObject,
    rank_object_matches,
)
from datalic_db_core.security import quote_identifier, validate_identifier


class RedshiftObjectListMixin(BaseSQLObjectListMixin):
    """Implements ``SupportsObjectList`` for Amazon Redshift.

    Mixed in after :class:`BaseSQLColumnStatsMixin` (whose
    ``_execute_stats_query`` / ``_get_schema`` hooks this reuses). Schemas,
    tables and views use the inherited ANSI ``information_schema`` handlers;
    matviews and functions/procedures are overridden below for Redshift's
    real catalogs.
    """

    OBJECT_CATEGORIES = [
        CAT_SCHEMAS,
        CAT_TABLES,
        CAT_VIEWS,
        CAT_MATVIEWS,
        CAT_FUNCTIONS,
        CAT_PROCEDURES,
    ]

    def _object_handlers(self) -> dict[str, Callable[[str], Awaitable[list[DbObject]]]]:
        # Keep the inherited ANSI handlers for schemas/tables/views; replace
        # functions/procedures (routine_type unreliable on Redshift) and add
        # matviews (no pg_matviews — STV_MV_INFO instead).
        return {
            **super()._object_handlers(),
            "matviews": self._list_matviews,
            "functions": self._list_functions,
            "procedures": self._list_procedures,
        }

    async def _list_matviews(self, schema: str) -> list[DbObject]:
        # STV_MV_INFO is the Redshift system view exposing materialized views;
        # its `schema`/`name` columns are the real matview identifiers.
        rows = await self._execute_stats_query(
            f"SELECT name FROM stv_mv_info WHERE schema = '{schema}' ORDER BY name"
        )
        return [
            DbObject(r["name"], "matviews", namespace=schema, native_type="MATERIALIZED VIEW")
            for r in rows
        ]

    async def _list_functions(self, schema: str) -> list[DbObject]:
        rows = await self._execute_stats_query(
            "SELECT p.proname FROM pg_proc p "
            "JOIN pg_namespace n ON n.oid = p.pronamespace "
            f"WHERE n.nspname = '{schema}' AND p.prokind = 'f' "
            "ORDER BY p.proname"
        )
        return [
            DbObject(r["proname"], "functions", namespace=schema, native_type="FUNCTION")
            for r in rows
        ]

    async def _list_procedures(self, schema: str) -> list[DbObject]:
        rows = await self._execute_stats_query(
            "SELECT p.proname FROM pg_proc p "
            "JOIN pg_namespace n ON n.oid = p.pronamespace "
            f"WHERE n.nspname = '{schema}' AND p.prokind = 'p' "
            "ORDER BY p.proname"
        )
        return [
            DbObject(r["proname"], "procedures", namespace=schema, native_type="PROCEDURE")
            for r in rows
        ]


# Categories whose CREATE/definition text get_object_ddl can render on Redshift.
# Redshift is Postgres-derived but only a subset of pg_get_*def is available:
# pg_get_viewdef works for plain views, but Redshift has no pg_get_functiondef /
# pg_get_triggerdef, and materialized views live in STV_MV_INFO with no reliable
# definition column — so functions, procedures and matviews can't be faithfully
# reconstructed here and are excluded. Tables delegate to the host get_ddl.
# Anything outside this set raises ValueError before any catalog query.
_DDL_CATEGORIES = frozenset({"tables", "views"})


class RedshiftObjectDDLMixin:
    """Implements ``SupportsObjectDDL`` for Amazon Redshift.

    Uses Redshift's ``pg_get_viewdef`` (the one server-side definition function
    Redshift ships) for views, wrapping the bare body it returns in a
    ``CREATE OR REPLACE VIEW`` header. Tables delegate to the host connector's
    ``get_ddl``. All dialect SQL stays here. Executes through the
    same ``_execute_stats_query`` hook the sibling mixins use, and reads
    ``self._schema`` for the default namespace.
    """

    _schema: str

    async def get_object_ddl(
        self, name: str, category: str, namespace: str | None = None
    ) -> str:
        if category not in _DDL_CATEGORIES:
            raise ValueError(f"no DDL for object category: {category}")

        schema = namespace or self._schema
        validate_identifier(name, "object name")
        validate_identifier(schema, "schema name")
        qualified = f"{quote_identifier(schema)}.{quote_identifier(name)}"

        if category == "tables":
            get_ddl = getattr(self, "get_ddl", None)
            if get_ddl is None:
                raise ValueError(f"no DDL for object category: {category}")
            return await get_ddl(name, schema)

        # category == "views" — the only catalog-backed DDL Redshift can render.
        rows = await self._execute_stats_query(
            "SELECT pg_get_viewdef(c.oid, true) AS body "
            "FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
            f"WHERE n.nspname = '{schema}' AND c.relname = '{name}' "
            "AND c.relkind = 'v'"
        )
        if not rows:
            raise ValueError(f"view not found: {schema}.{name}")
        return f"CREATE OR REPLACE VIEW {qualified} AS\n{rows[0]['body']}"


# Per-source cap before ranking — bounds the catalog scan on a large schema so
# one source can't crowd out the others or blow up the response. The final
# rank_object_matches result is trimmed to the caller's limit.
_SEARCH_SCAN_CAP = 200


class RedshiftObjectSearchMixin:
    """Implements ``SupportsObjectSearch`` for Amazon Redshift.

    Scans ``information_schema`` (tables/views, columns) and ``pg_proc``
    (functions/procedures) for names matching a case-insensitive substring,
    then defers ranking to the shared dialect-agnostic ``rank_object_matches``.
    The ``ILIKE`` scan SQL is the dialect-specific part and stays here. Redshift supports ``ILIKE`` and ``information_schema``;
    pg_catalog / information_schema themselves are excluded from results.
    Executes through the same ``_execute_stats_query`` hook as the sibling
    mixins.
    """

    async def search_objects(self, query: str, limit: int = 50) -> list[DbObject]:
        like = query.replace("'", "''")
        cap = _SEARCH_SCAN_CAP

        tables = await self._execute_stats_query(
            "SELECT table_name AS name, table_schema AS ns, table_type AS tt "
            "FROM information_schema.tables "
            "WHERE table_schema NOT IN ('pg_catalog', 'information_schema') "
            f"AND table_name ILIKE '%{like}%' ORDER BY table_name LIMIT {cap}"
        )
        columns = await self._execute_stats_query(
            "SELECT column_name AS name, table_schema AS ns, table_name AS tbl "
            "FROM information_schema.columns "
            "WHERE table_schema NOT IN ('pg_catalog', 'information_schema') "
            f"AND column_name ILIKE '%{like}%' ORDER BY column_name LIMIT {cap}"
        )
        procs = await self._execute_stats_query(
            "SELECT p.proname AS name, n.nspname AS ns, p.prokind AS kind "
            "FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace "
            "WHERE n.nspname NOT IN ('pg_catalog', 'information_schema') "
            f"AND p.prokind IN ('f', 'p') AND p.proname ILIKE '%{like}%' "
            f"ORDER BY p.proname LIMIT {cap}"
        )

        hits: list[DbObject] = []
        for r in tables:
            cat = "views" if r["tt"] == "VIEW" else "tables"
            hits.append(DbObject(r["name"], cat, namespace=r["ns"], native_type=r["tt"]))
        for r in columns:
            hits.append(DbObject(r["name"], "columns", namespace=r["ns"],
                                 native_type="COLUMN", meta={"table": r["tbl"]}))
        for r in procs:
            cat = "functions" if r["kind"] == "f" else "procedures"
            hits.append(DbObject(r["name"], cat, namespace=r["ns"],
                                 native_type=cat[:-1].upper()))

        return rank_object_matches(query, hits)[:limit]
