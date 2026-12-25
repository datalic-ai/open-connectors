"""Trino object catalog — `SupportsObjectList` via the shared ANSI base.

Trino is a federating engine: a connection targets one catalog (a backing data
source), and that catalog exposes ANSI ``information_schema`` views scoped to
itself. So schemas/tables/views come from the shared
:class:`~datalic_db_core.sql_object_list.BaseSQLObjectListMixin` ANSI handlers
verbatim. What Trino adds on top:

- **Catalogs** — the federation roots, listed by ``SHOW CATALOGS``. This is the
  one category that has no ``information_schema`` equivalent and ignores the
  schema arg.
- **Materialized views** — Trino lists these in ``information_schema.tables``
  with ``table_type = 'MATERIALIZED VIEW'`` (the base tables handler filters to
  ``'BASE TABLE'``, so matviews need their own table-type-filtered query).
- **Functions** — ``SHOW FUNCTIONS`` returns one row per overload/signature, so
  the names are de-duplicated; it ignores the schema arg (Trino functions are
  engine/plugin-global, not schema-scoped).

All dialect SQL lives here, never in the cross-dialect engine. An unknown
category raises ``ValueError`` rather than returning a misleading empty list —
that guard lives in the shared base's :meth:`list_objects`.
"""

from __future__ import annotations

from typing import Awaitable, Callable

from datalic_db_core import (
    BaseSQLObjectListMixin,
    CAT_FUNCTIONS,
    CAT_MATVIEWS,
    CAT_SCHEMAS,
    CAT_TABLES,
    CAT_VIEWS,
    DbObject,
    ObjectCategory,
    rank_object_matches,
)
from datalic_db_core.security import validate_identifier

# Catalogs are the federation roots — Trino's distinguishing top-level object,
# above schemas. No DDL (a catalog is a connector configuration, not a CREATE
# statement) but it has children (schemas).
CAT_CATALOGS = ObjectCategory(
    "catalogs", "Catalogs", "folder", has_ddl=False, has_children=True, native_term="CATALOG"
)


class TrinoObjectListMixin(BaseSQLObjectListMixin):
    """Implements ``SupportsObjectList`` for Trino (and Presto).

    Reuses the shared ANSI ``information_schema`` handlers for
    schemas/tables/views and adds Trino-specific handlers for catalogs,
    materialized views, and functions. Relies on the host connector's
    ``_execute_stats_query`` (returns dict rows keyed by the cursor's column
    names) and ``_schema``, exactly like the sibling stats mixin.
    """

    OBJECT_CATEGORIES = [
        CAT_CATALOGS,
        CAT_SCHEMAS,
        CAT_TABLES,
        CAT_VIEWS,
        CAT_MATVIEWS,
        CAT_FUNCTIONS,
    ]

    def _object_handlers(self) -> dict[str, Callable[[str], Awaitable[list[DbObject]]]]:
        # Keep the ANSI schemas/tables/views handlers; replace functions (ANSI
        # routines don't capture Trino's plugin functions) and add catalogs +
        # matviews.
        return {
            **super()._object_handlers(),
            "catalogs": self._list_catalogs,
            "matviews": self._list_matviews,
            "functions": self._list_functions,
        }

    async def _list_catalogs(self, schema: str) -> list[DbObject]:
        # SHOW CATALOGS has no information_schema equivalent and is not
        # schema-scoped — the schema arg is ignored.
        rows = await self._execute_stats_query("SHOW CATALOGS")
        out: list[DbObject] = []
        for r in rows:
            name = _first_value(r, ("Catalog", "catalog"))
            if name:
                out.append(DbObject(name, "catalogs", native_type="CATALOG"))
        return out

    async def _list_matviews(self, schema: str) -> list[DbObject]:
        # Trino surfaces materialized views in information_schema.tables under a
        # distinct table_type; the base tables handler filters to 'BASE TABLE'
        # and so excludes them.
        rows = await self._execute_stats_query(
            "SELECT table_name FROM information_schema.tables "
            f"WHERE table_schema = '{schema}' AND table_type = 'MATERIALIZED VIEW' "
            "ORDER BY table_name"
        )
        return [
            DbObject(r["table_name"], "matviews", namespace=schema, native_type="MATERIALIZED VIEW")
            for r in rows
        ]

    async def _list_functions(self, schema: str) -> list[DbObject]:
        # SHOW FUNCTIONS lists every overload/signature — one row per argument
        # list — and is engine-global, not schema-scoped (the schema arg is
        # ignored). De-dupe by name, preserving first-seen order.
        rows = await self._execute_stats_query("SHOW FUNCTIONS")
        seen: set[str] = set()
        out: list[DbObject] = []
        for r in rows:
            name = _first_value(r, ("Function", "function", "function_name"))
            if name and name not in seen:
                seen.add(name)
                out.append(DbObject(name, "functions", native_type="FUNCTION"))
        return out


# Categories whose CREATE text get_object_ddl can render. Of the categories
# TrinoObjectListMixin declares, only tables/views/matviews have has_ddl=True
# (catalogs are connector config, schemas are namespaces, and Trino's SHOW
# FUNCTIONS exposes signatures but no CREATE text — functions has_ddl=False).
# Anything outside this set raises ValueError before any query.
_DDL_CATEGORIES = frozenset({"tables", "views", "matviews"})


class TrinoObjectDDLMixin:
    """Implements ``SupportsObjectDDL`` for Trino (and Presto).

    Trino exposes native ``SHOW CREATE TABLE`` / ``SHOW CREATE VIEW`` /
    ``SHOW CREATE MATERIALIZED VIEW`` statements, each returning one row with a
    single column holding the full ``CREATE`` text. We delegate to those so the
    rendered DDL matches what Trino itself emits. All dialect SQL stays here. Relies on the host
    connector's ``_execute_stats_query`` (dict rows keyed by column name),
    ``_catalog`` and ``_schema``, exactly like the sibling mixins.
    """

    _schema: str
    _catalog: str

    async def get_object_ddl(
        self, name: str, category: str, namespace: str | None = None
    ) -> str:
        if category not in _DDL_CATEGORIES:
            raise ValueError(f"no DDL for object category: {category}")

        schema = namespace or self._schema
        validate_identifier(name, "object name")
        validate_identifier(schema, "schema name")
        # Trino qualifies as catalog.schema.name; the catalog is the federation
        # root the connection targets. Double-quote each part so identifier case
        # is preserved (ANSI quoting, same style as list_tables).
        qualified = f'"{self._catalog}"."{schema}"."{name}"'

        if category == "tables":
            stmt = f"SHOW CREATE TABLE {qualified}"
        elif category == "views":
            stmt = f"SHOW CREATE VIEW {qualified}"
        elif category == "matviews":
            stmt = f"SHOW CREATE MATERIALIZED VIEW {qualified}"
        else:
            # _DDL_CATEGORIES is fully covered above; a new entry without a
            # branch falls through here — fail loudly rather than query.
            raise ValueError(f"unhandled DDL category: {category}")

        rows = await self._execute_stats_query(stmt)
        if not rows:
            raise ValueError(f"{category[:-1]} not found: {schema}.{name}")
        ddl = _first_value(
            rows[0], ("Create Table", "Create View", "Create Materialized View")
        )
        if ddl is None:
            raise ValueError(f"{category[:-1]} not found: {schema}.{name}")
        return ddl


# Per-source cap before ranking — bounds the catalog scan on a large schema so
# one source can't crowd out the others or blow up the response. The final
# rank_object_matches result is trimmed to the caller's limit.
_SEARCH_SCAN_CAP = 200


class TrinoObjectSearchMixin:
    """Implements ``SupportsObjectSearch`` for Trino (and Presto).

    Scans the current catalog's ANSI ``information_schema`` for tables, views,
    and columns whose name matches (case-insensitive substring), then defers
    ranking to the shared dialect-agnostic ``rank_object_matches``. Trino's
    ``LIKE`` is case-sensitive, so the scan lowercases both sides
    (``LOWER(name) LIKE ?``). The scan SQL is the dialect-specific part and stays
    here; the ranking is identical across dialects. Relies on the
    host connector's ``_execute_stats_query`` like the sibling mixins.
    """

    async def search_objects(self, query: str, limit: int = 50) -> list[DbObject]:
        # information_schema is the current catalog's view of itself; the scan
        # is scoped to that catalog by Trino. Trino's LIKE is case-sensitive, so
        # both sides are lowercased: LOWER(name) LIKE '%<lowered query>%'. The
        # pattern is inlined as an escaped SQL literal (the connector's stats
        # execution path runs the SQL string verbatim, like the sibling
        # object-list handlers), so any single quotes in the fragment are
        # doubled to keep it a single string literal.
        pattern = "%" + query.lower().replace("'", "''") + "%"

        tables = await self._execute_stats_query(
            "SELECT table_name, table_schema, table_type "
            "FROM information_schema.tables "
            "WHERE table_schema <> 'information_schema' "
            f"AND LOWER(table_name) LIKE '{pattern}' "
            f"ORDER BY table_name LIMIT {_SEARCH_SCAN_CAP}"
        )
        columns = await self._execute_stats_query(
            "SELECT column_name, table_schema, table_name "
            "FROM information_schema.columns "
            "WHERE table_schema <> 'information_schema' "
            f"AND LOWER(column_name) LIKE '{pattern}' "
            f"ORDER BY column_name LIMIT {_SEARCH_SCAN_CAP}"
        )

        hits: list[DbObject] = []
        for r in tables:
            tt = r.get("table_type") or ""
            cat = "views" if tt == "VIEW" else (
                "matviews" if tt == "MATERIALIZED VIEW" else "tables")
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


def _first_value(row: dict, keys: tuple[str, ...]) -> str | None:
    """Return the first present, non-empty value among ``keys``.

    ``SHOW`` statements name their columns with Trino's own casing (e.g.
    ``Catalog``, ``Function``), which the dbapi cursor reports verbatim. Trying
    the known spellings keeps the handler robust to that casing without
    hardcoding one.
    """
    for k in keys:
        if k in row and row[k] is not None:
            return str(row[k])
    return None
