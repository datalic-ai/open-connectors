"""Athena object catalog — ``SupportsObjectList`` / ``SupportsObjectDDL`` /
``SupportsObjectSearch`` backed by the Glue Data Catalog.

Athena's metadata lives in AWS Glue, not in a queryable system catalog the
connection can reach for free: an ``information_schema`` query is a full
(billed) Athena query execution, while a Glue API call is a fast metadata
read. So the navigator handlers here call Glue directly:

- **Schemas** — Glue databases (``GetDatabases``).
- **Tables** — Glue tables whose ``TableType`` is not ``VIRTUAL_VIEW``.
- **Views** — Glue tables with ``TableType = 'VIRTUAL_VIEW'`` (Athena views
  are stored as Glue table records with the view text in ``ViewOriginalText``).

DDL rendering is the exception: Glue stores no CREATE text for tables, so
``get_object_ddl`` runs Athena's native ``SHOW CREATE TABLE`` / ``SHOW
CREATE VIEW`` — one real query execution, matching what Athena itself
emits. An unknown category raises ``ValueError`` rather than returning a
misleading empty list.
"""

from __future__ import annotations

from typing import Any, Awaitable, Callable

from datalic_db_core import (
    CAT_SCHEMAS,
    CAT_TABLES,
    CAT_VIEWS,
    DbObject,
    ObjectCategory,
    rank_object_matches,
)
from datalic_db_core.security import validate_identifier


class AthenaObjectListMixin:
    """Implements ``SupportsObjectList`` for Athena via Glue.

    Relies on the host connector's ``_glue`` client, ``_glue_tables``
    helper, and ``_database`` default scope.
    """

    OBJECT_CATEGORIES: list[ObjectCategory] = [CAT_SCHEMAS, CAT_TABLES, CAT_VIEWS]

    async def list_object_categories(self) -> list[ObjectCategory]:
        return list(self.OBJECT_CATEGORIES)

    def _object_handlers(self) -> dict[str, Callable[[str], Awaitable[list[DbObject]]]]:
        return {
            "schemas": self._list_object_schemas,
            "tables": self._list_object_tables,
            "views": self._list_object_views,
        }

    async def list_objects(self, category: str, namespace: str | None = None) -> list[DbObject]:
        if category not in {c.key for c in self.OBJECT_CATEGORIES}:
            raise ValueError(f"unknown object category: {category}")
        handler = self._object_handlers().get(category)
        if handler is None:
            # Declared in OBJECT_CATEGORIES but no listing handler — a driver
            # added a category without wiring it. Fail loudly.
            raise ValueError(f"unhandled object category: {category}")
        await self.connect()
        schema = namespace or self._database
        if schema:
            validate_identifier(schema, "schema name")
        return await handler(schema)

    async def _list_object_schemas(self, schema: str) -> list[DbObject]:
        # Glue databases — the catalog-wide roots; the schema arg is ignored.
        names = await self.list_schemas()
        return [DbObject(n, "schemas", native_type="DATABASE") for n in names]

    async def _list_object_tables(self, schema: str) -> list[DbObject]:
        tables = await self._glue_tables(schema)
        return [
            DbObject(
                t["Name"], "tables", namespace=schema,
                native_type=t.get("TableType", "EXTERNAL_TABLE"),
                meta={"location": t.get("StorageDescriptor", {}).get("Location")},
            )
            for t in sorted(tables, key=lambda t: t["Name"])
            if t.get("TableType") != "VIRTUAL_VIEW"
        ]

    async def _list_object_views(self, schema: str) -> list[DbObject]:
        tables = await self._glue_tables(schema)
        return [
            DbObject(t["Name"], "views", namespace=schema, native_type="VIRTUAL_VIEW")
            for t in sorted(tables, key=lambda t: t["Name"])
            if t.get("TableType") == "VIRTUAL_VIEW"
        ]


# Categories whose CREATE text get_object_ddl can render. Schemas are Glue
# namespaces with no CREATE text worth rendering. Anything outside this set
# raises ValueError before any query.
_DDL_CATEGORIES = frozenset({"tables", "views"})


class AthenaObjectDDLMixin:
    """Implements ``SupportsObjectDDL`` for Athena.

    Delegates to Athena's native ``SHOW CREATE TABLE`` / ``SHOW CREATE
    VIEW`` so the rendered DDL matches what Athena itself emits. Each call
    is a real query execution (start/poll/fetch) — Glue stores no CREATE
    text. The statement result is one line per row; the lines are joined.
    """

    async def get_object_ddl(
        self, name: str, category: str, namespace: str | None = None
    ) -> str:
        if category not in _DDL_CATEGORIES:
            raise ValueError(f"no DDL for object category: {category}")

        schema = namespace or self._database
        validate_identifier(name, "object name")
        validate_identifier(schema, "schema name")
        # SHOW CREATE takes the unquoted db.table form; both parts were
        # identifier-validated above so the composition is safe.
        qualified = f"{schema}.{name}"

        if category == "tables":
            stmt = f"SHOW CREATE TABLE {qualified}"
        elif category == "views":
            stmt = f"SHOW CREATE VIEW {qualified}"
        else:
            # _DDL_CATEGORIES is fully covered above; a new entry without a
            # branch falls through here — fail loudly rather than query.
            raise ValueError(f"unhandled DDL category: {category}")

        resp = await self.execute(stmt, max_rows=10_000)
        lines = [str(next(iter(r.values()), "")) for r in resp.rows]
        ddl = "\n".join(lines).strip()
        if not ddl:
            raise ValueError(f"{category[:-1]} not found: {schema}.{name}")
        return ddl


# Cap on how many Glue table records a search scans — bounds the metadata
# sweep on a huge database so one search can't take seconds of API paging.
_SEARCH_SCAN_CAP = 500


class AthenaObjectSearchMixin:
    """Implements ``SupportsObjectSearch`` for Athena via Glue.

    Sweeps the pinned Glue database's table records once and matches
    table/view/column names client-side (case-insensitive substring) —
    Glue has no server-side name search, and an ``information_schema``
    scan would be a billed Athena query. Ranking defers to the shared
    dialect-agnostic ``rank_object_matches``.
    """

    async def search_objects(self, query: str, limit: int = 50) -> list[DbObject]:
        await self.connect()
        needle = query.lower()
        tables = (await self._glue_tables(self._database))[:_SEARCH_SCAN_CAP]

        hits: list[DbObject] = []
        for t in tables:
            name = t["Name"]
            is_view = t.get("TableType") == "VIRTUAL_VIEW"
            if needle in name.lower():
                hits.append(DbObject(
                    name,
                    "views" if is_view else "tables",
                    namespace=self._database,
                    native_type=t.get("TableType", ""),
                ))
            columns: list[dict[str, Any]] = list(
                t.get("StorageDescriptor", {}).get("Columns", [])
            ) + list(t.get("PartitionKeys", []))
            for col in columns:
                if needle in col.get("Name", "").lower():
                    hits.append(DbObject(
                        col["Name"], "columns", namespace=self._database,
                        native_type="COLUMN", meta={"table": name},
                    ))

        return rank_object_matches(query, hits)[:limit]
