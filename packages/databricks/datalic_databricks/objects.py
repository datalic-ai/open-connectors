"""Databricks (Unity Catalog) object catalog — `SupportsObjectList` impl.

Declares Databricks' own object taxonomy directly (NOT the shared ANSI-SQL
base), because Unity Catalog's three-level namespace
(``catalog`` → ``schema`` → object) and its volumes are not part of the
generic SQL family. The taxonomy is: catalogs, schemas, tables, views,
functions, and Unity Catalog volumes.

All dialect SQL lives here, never in the cross-dialect engine. The
category set is data the UI renders verbatim. An unknown category passed to
:meth:`list_objects` raises ``ValueError`` rather than returning a
misleading empty list.

Sources used per category:
- catalogs: ``SHOW CATALOGS`` (cluster-wide; ignores the namespace arg).
- schemas: ``{catalog}.information_schema.schemata``.
- tables:  ``{catalog}.information_schema.tables`` filtered to managed /
  external / base tables.
- views:   ``{catalog}.information_schema.views``.
- functions: ``{catalog}.information_schema.routines`` (Unity Catalog exposes
  user-defined routines here).
- volumes: ``{catalog}.information_schema.volumes`` (Unity Catalog volumes).

Unity Catalog exposes an ``information_schema`` under each catalog, so every
schema-scoped query is catalog-qualified (``catalog.information_schema.X``).
"""

from __future__ import annotations

from datalic_db_core import DbObject, ObjectCategory, rank_object_matches
from datalic_db_core.security import validate_identifier


# Ordered as the navigator tree should render them. ``catalogs`` is
# cluster-wide and ignores the namespace arg; the rest scope to a schema
# (defaulting to the connection's schema when omitted) within self._catalog.
_CATEGORIES: list[ObjectCategory] = [
    ObjectCategory("catalogs", "Catalogs", "database", has_ddl=False, has_children=True, native_term="CATALOG"),
    ObjectCategory("schemas", "Schemas", "folder", has_ddl=False, has_children=True, native_term="SCHEMA"),
    ObjectCategory("tables", "Tables", "table", has_ddl=True, has_children=True, native_term="TABLE"),
    ObjectCategory("views", "Views", "eye", has_ddl=True, has_children=True, native_term="VIEW"),
    ObjectCategory("functions", "Functions", "function", has_ddl=False, has_children=False, native_term="FUNCTION"),
    ObjectCategory("volumes", "Volumes", "package", has_ddl=False, has_children=False, native_term="VOLUME"),
]

_CATEGORY_KEYS = frozenset(c.key for c in _CATEGORIES)


class DatabricksObjectListMixin:
    """Implements ``SupportsObjectList`` for Databricks (Unity Catalog).

    Relies on the host connector providing ``self._catalog`` (the Unity
    Catalog catalog), ``self._schema`` (the default schema), and the async
    ``self._execute_stats_query`` helper that runs SQL and returns
    ``list[dict]`` — exactly like the column-stats mixin.
    """

    _catalog: str
    _schema: str

    async def list_object_categories(self) -> list[ObjectCategory]:
        return list(_CATEGORIES)

    async def list_objects(
        self, category: str, namespace: str | None = None
    ) -> list[DbObject]:
        if category not in _CATEGORY_KEYS:
            raise ValueError(f"unknown object category: {category}")

        catalog = self._catalog
        # Schema-scoped categories default to the connection's schema; the
        # cluster-wide one (catalogs) ignores the namespace arg.
        schema = namespace or self._schema

        if category == "catalogs":
            # Cluster-wide — no catalog/schema interpolation. SHOW CATALOGS
            # returns one row per catalog; the catalog name is the first column.
            rows = await self._execute_stats_query("SHOW CATALOGS")
            return [
                DbObject(_first_value(r), "catalogs", native_type="CATALOG")
                for r in rows
            ]

        validate_identifier(catalog, "catalog name")

        if category == "schemas":
            rows = await self._execute_stats_query(
                f"SELECT schema_name FROM {catalog}.information_schema.schemata "
                f"ORDER BY schema_name"
            )
            return [
                DbObject(r["schema_name"], "schemas", native_type="SCHEMA")
                for r in rows
            ]

        validate_identifier(schema, "schema name")

        if category == "tables":
            rows = await self._execute_stats_query(
                f"SELECT table_name FROM {catalog}.information_schema.tables "
                f"WHERE table_schema = '{schema}' "
                f"AND table_type IN ('MANAGED','EXTERNAL','BASE TABLE') "
                f"ORDER BY table_name"
            )
            return [
                DbObject(r["table_name"], "tables", namespace=schema, native_type="TABLE")
                for r in rows
            ]

        if category == "views":
            rows = await self._execute_stats_query(
                f"SELECT table_name FROM {catalog}.information_schema.views "
                f"WHERE table_schema = '{schema}' ORDER BY table_name"
            )
            return [
                DbObject(r["table_name"], "views", namespace=schema, native_type="VIEW")
                for r in rows
            ]

        if category == "functions":
            rows = await self._execute_stats_query(
                f"SELECT routine_name FROM {catalog}.information_schema.routines "
                f"WHERE routine_schema = '{schema}' ORDER BY routine_name"
            )
            return [
                DbObject(r["routine_name"], "functions", namespace=schema, native_type="FUNCTION")
                for r in rows
            ]

        if category == "volumes":
            rows = await self._execute_stats_query(
                f"SELECT volume_name FROM {catalog}.information_schema.volumes "
                f"WHERE volume_schema = '{schema}' ORDER BY volume_name"
            )
            return [
                DbObject(r["volume_name"], "volumes", namespace=schema, native_type="VOLUME")
                for r in rows
            ]

        # Every key in _CATEGORY_KEYS is handled above; reaching here means a
        # category was added to the list without a branch — fail loudly.
        raise ValueError(f"unhandled object category: {category}")


def _first_value(row: dict) -> str:
    """First column value of a row dict.

    ``SHOW CATALOGS`` names its single column differently across Databricks
    runtime versions (``catalog`` / ``catalogName`` / ``catalog_name``), so
    take the first value rather than hardcoding a column name.
    """
    return str(next(iter(row.values())))


# Categories whose CREATE text get_object_ddl can render. Only tables and
# views: Databricks' ``SHOW CREATE TABLE`` covers both (a view is a relation
# to that statement). Everything else (catalogs, schemas, functions, volumes)
# has no clean single CREATE — Unity Catalog functions only expose
# ``DESCRIBE FUNCTION EXTENDED`` — so they stay out of this set and their
# ObjectCategory.has_ddl is False to match. An out-of-set category raises
# ValueError before any query runs.
_DDL_CATEGORIES = frozenset({"tables", "views"})


class DatabricksObjectDDLMixin:
    """Implements ``SupportsObjectDDL`` for Databricks (Unity Catalog).

    Databricks emits a relation's full CREATE via ``SHOW CREATE TABLE
    <catalog.schema.name>`` — the same statement covers tables and views, both
    returning a single row whose ``createtab_stmt`` column holds the DDL. All
    dialect SQL stays here. Relies on the host connector providing
    ``self._catalog`` / ``self._schema`` and the async ``self.get_ddl`` (tables)
    + ``self._execute_stats_query`` (views) helpers, exactly like the sibling
    mixins.
    """

    _catalog: str
    _schema: str

    async def get_object_ddl(
        self, name: str, category: str, namespace: str | None = None
    ) -> str:
        if category not in _DDL_CATEGORIES:
            raise ValueError(f"no DDL for object category: {category}")

        schema = namespace or self._schema
        validate_identifier(name, "object name")
        validate_identifier(schema, "schema name")
        validate_identifier(self._catalog, "catalog name")

        if category == "tables":
            # Tables delegate to the host connector's existing table-DDL path,
            # which already runs SHOW CREATE TABLE and joins the createtab_stmt
            # rows — no need to duplicate that here.
            return await self.get_ddl(name, schema)

        if category == "views":
            qualified = f"{self._catalog}.{schema}.{name}"
            rows = await self._execute_stats_query(f"SHOW CREATE TABLE {qualified}")
            if not rows:
                raise ValueError(f"view not found: {self._catalog}.{schema}.{name}")
            return "\n".join(_first_value(r) for r in rows)

        # _DDL_CATEGORIES is fully covered above; a new entry without a branch
        # falls through to here — fail loudly rather than return "".
        raise ValueError(f"unhandled DDL category: {category}")


# Per-source cap before ranking — bounds the catalog scan on a large schema so
# one source can't crowd out the others or blow up the response. The final
# rank_object_matches result is trimmed to the caller's limit.
_SEARCH_SCAN_CAP = 200


class DatabricksObjectSearchMixin:
    """Implements ``SupportsObjectSearch`` for Databricks (Unity Catalog).

    Scans the catalog-scoped ``information_schema.tables`` and
    ``information_schema.columns`` for names matching (case-insensitive
    substring), then defers ranking to the shared dialect-agnostic
    ``rank_object_matches``. The ``LIKE`` scan SQL is the dialect-specific part
    and stays here; the ranking is identical across dialects. Each
    scan is scoped to ``self._catalog`` and capped to bound the response.
    Relies on ``self._catalog`` and ``self._execute_stats_query`` like the
    sibling mixins.
    """

    _catalog: str

    async def search_objects(self, query: str, limit: int = 50) -> list[DbObject]:
        validate_identifier(self._catalog, "catalog name")
        # LOWER(...) LIKE LOWER('%q%') is the Databricks/Spark case-insensitive
        # substring match (no ILIKE). The query is escaped into the literal; the
        # catalog name is validated above so it can be interpolated.
        esc = query.replace("'", "''")
        pattern = f"%{esc}%"

        tables = await self._execute_stats_query(
            f"SELECT table_name, table_schema, table_type "
            f"FROM {self._catalog}.information_schema.tables "
            f"WHERE LOWER(table_name) LIKE LOWER('{pattern}') "
            f"ORDER BY table_name LIMIT {_SEARCH_SCAN_CAP}"
        )
        columns = await self._execute_stats_query(
            f"SELECT column_name, table_schema, table_name "
            f"FROM {self._catalog}.information_schema.columns "
            f"WHERE LOWER(column_name) LIKE LOWER('{pattern}') "
            f"ORDER BY column_name LIMIT {_SEARCH_SCAN_CAP}"
        )

        hits: list[DbObject] = []
        for r in tables:
            tt = r["table_type"]
            cat = "views" if tt == "VIEW" else "tables"
            hits.append(
                DbObject(r["table_name"], cat, namespace=r["table_schema"], native_type=tt)
            )
        for r in columns:
            hits.append(
                DbObject(
                    r["column_name"], "columns", namespace=r["table_schema"],
                    native_type="COLUMN", meta={"table": r["table_name"]},
                )
            )

        return rank_object_matches(query, hits)[:limit]
