"""BigQuery object catalog — `SupportsObjectList` for BigQuery.

Declares BigQuery's OWN object taxonomy (datasets, tables, views,
materialized views, routines, ML models, external tables) directly — NOT the
shared ANSI-SQL base, because BigQuery's catalog differs materially:

- "schema" is a *dataset*; INFORMATION_SCHEMA is dataset-qualified
  (``\\`<dataset>\\`.INFORMATION_SCHEMA.TABLES``), not a flat catalog scan.
- Materialized views and external tables are distinct ``table_type`` values
  (``MATERIALIZED VIEW`` / ``EXTERNAL``) on the same TABLES view.
- Routines (UDFs + stored procedures) and BigQuery ML models have their own
  INFORMATION_SCHEMA views (ROUTINES, MODELS) with no ANSI-SQL analogue.

All dialect SQL lives here, never in the cross-dialect engine. The
category set is data the UI renders verbatim. An unknown category passed to
:meth:`list_objects` raises ``ValueError`` rather than returning a
misleading empty list.

Scheduled queries are intentionally NOT a category here: they live in the
BigQuery Data Transfer API, not in any INFORMATION_SCHEMA view, so there is no
SQL catalog source for them. Shipping an always-empty category would mislead
the UI into rendering a node that can never populate, so it is omitted (a
future capability backed by the Transfer API can add it).
"""

from __future__ import annotations

from datalic_db_core import DbObject, ObjectCategory, rank_object_matches
from datalic_db_core.security import validate_identifier


# Ordered as the navigator tree should render them. ``datasets`` is
# project-wide and ignores the namespace arg; the rest scope to a dataset
# (defaulting to the connection's dataset when omitted).
_CATEGORIES: list[ObjectCategory] = [
    ObjectCategory("datasets", "Datasets", "folder", has_ddl=False, has_children=True, native_term="DATASET"),
    ObjectCategory("tables", "Tables", "table", has_ddl=True, has_children=True, native_term="TABLE"),
    ObjectCategory("views", "Views", "eye", has_ddl=True, has_children=True, native_term="VIEW"),
    ObjectCategory("matviews", "Materialized views", "layers", has_ddl=True, has_children=True, native_term="MATERIALIZED VIEW"),
    ObjectCategory("routines", "Routines", "function", has_ddl=True, has_children=False, native_term="ROUTINE"),
    ObjectCategory("models", "ML models", "braces", has_ddl=False, has_children=False, native_term="MODEL"),
    ObjectCategory("external_tables", "External tables", "share-2", has_ddl=True, has_children=True, native_term="EXTERNAL TABLE"),
]

_CATEGORY_KEYS = frozenset(c.key for c in _CATEGORIES)

# table_type discriminator on INFORMATION_SCHEMA.TABLES for the categories
# that all read that one view, differing only by filter value.
_TABLE_TYPE_BY_CATEGORY = {
    "tables": "BASE TABLE",
    "views": "VIEW",
    "matviews": "MATERIALIZED VIEW",
    "external_tables": "EXTERNAL",
}


class BigQueryObjectListMixin:
    """Implements ``SupportsObjectList`` for BigQuery.

    Relies on the host connector providing ``self._dataset`` (the default
    dataset) and ``self.execute(sql)`` returning a ``QueryResponse`` whose
    ``.rows`` is a ``list[dict]`` — exactly the BigQuery connector's shape.
    """

    _dataset: str

    async def list_object_categories(self) -> list[ObjectCategory]:
        return list(_CATEGORIES)

    async def list_objects(
        self, category: str, namespace: str | None = None
    ) -> list[DbObject]:
        if category not in _CATEGORY_KEYS:
            raise ValueError(f"unknown object category: {category}")

        # ``datasets`` is project-wide; every other category scopes to a
        # dataset (defaulting to the connection's dataset when omitted).
        if category == "datasets":
            resp = await self.execute(
                "SELECT schema_name FROM INFORMATION_SCHEMA.SCHEMATA "
                "ORDER BY schema_name",
                max_rows=0,
            )
            return [
                DbObject(r["schema_name"], "datasets", native_type="DATASET")
                for r in resp.rows
            ]

        dataset = namespace or self._dataset
        validate_identifier(dataset, "dataset name")
        ds = f"`{dataset}`"

        if category in _TABLE_TYPE_BY_CATEGORY:
            table_type = _TABLE_TYPE_BY_CATEGORY[category]
            native = self._native_term_for(category)
            resp = await self.execute(
                f"SELECT table_name FROM {ds}.INFORMATION_SCHEMA.TABLES "
                f"WHERE table_type = '{table_type}' ORDER BY table_name",
                max_rows=0,
            )
            return [
                DbObject(r["table_name"], category, namespace=dataset, native_type=native)
                for r in resp.rows
            ]

        if category == "routines":
            # UDFs and stored procedures share INFORMATION_SCHEMA.ROUTINES;
            # routine_type ('FUNCTION' / 'PROCEDURE' / 'TABLE FUNCTION')
            # becomes the per-object native_type.
            resp = await self.execute(
                f"SELECT routine_name, routine_type FROM {ds}.INFORMATION_SCHEMA.ROUTINES "
                f"ORDER BY routine_name",
                max_rows=0,
            )
            return [
                DbObject(
                    r["routine_name"], "routines", namespace=dataset,
                    native_type=r.get("routine_type") or "ROUTINE",
                )
                for r in resp.rows
            ]

        if category == "models":
            # BigQuery ML models — requires BQML to be in use in the dataset.
            # INFORMATION_SCHEMA.MODELS is the documented BQ ML catalog view;
            # it returns no rows in a dataset with no models rather than error.
            resp = await self.execute(
                f"SELECT model_name FROM {ds}.INFORMATION_SCHEMA.MODELS "
                f"ORDER BY model_name",
                max_rows=0,
            )
            return [
                DbObject(r["model_name"], "models", namespace=dataset, native_type="MODEL")
                for r in resp.rows
            ]

        # Every key in _CATEGORY_KEYS is handled above; reaching here means a
        # category was added to the list without a branch — fail loudly.
        raise ValueError(f"unhandled object category: {category}")

    @staticmethod
    def _native_term_for(category: str) -> str:
        for c in _CATEGORIES:
            if c.key == category:
                return c.native_term
        raise ValueError(f"unknown object category: {category}")


# Categories whose CREATE/definition text get_object_ddl can render — exactly
# the ones whose ObjectCategory.has_ddl is True above. Tables, views,
# materialized views and external tables all expose their DDL through the
# ``ddl`` column on INFORMATION_SCHEMA.TABLES; routines (UDFs / stored
# procedures / table functions) through the ``ddl`` column on
# INFORMATION_SCHEMA.ROUTINES. Datasets and ML models have no such column, so
# they are excluded and a request for them raises ValueError.
_DDL_TABLES_CATEGORIES = frozenset({"tables", "views", "matviews", "external_tables"})
_DDL_CATEGORIES = _DDL_TABLES_CATEGORIES | {"routines"}


class BigQueryObjectDDLMixin:
    """Implements ``SupportsObjectDDL`` for BigQuery.

    BigQuery stores the CREATE statement for every relation in the ``ddl``
    column of ``INFORMATION_SCHEMA.TABLES`` (covering base tables, views,
    materialized views and external tables — they differ only by
    ``table_type``) and for every routine in the ``ddl`` column of
    ``INFORMATION_SCHEMA.ROUTINES``. So object DDL is just a dataset-scoped
    read of that column rather than a definition function we wrap (the
    Postgres approach). All dialect SQL stays here. Relies on the
    host connector providing ``self._dataset`` and ``self.execute(sql)``
    returning a ``QueryResponse`` whose ``.rows`` is a ``list[dict]`` — exactly
    the other mixins' shape.
    """

    _dataset: str

    async def get_object_ddl(
        self, name: str, category: str, namespace: str | None = None
    ) -> str:
        if category not in _DDL_CATEGORIES:
            raise ValueError(f"no DDL for object category: {category}")

        dataset = namespace or self._dataset
        validate_identifier(name, "object name")
        validate_identifier(dataset, "dataset name")
        ds = f"`{dataset}`"

        if category in _DDL_TABLES_CATEGORIES:
            resp = await self.execute(
                f"SELECT ddl FROM {ds}.INFORMATION_SCHEMA.TABLES "
                f"WHERE table_name = '{name}'",
                max_rows=0,
            )
        elif category == "routines":
            resp = await self.execute(
                f"SELECT ddl FROM {ds}.INFORMATION_SCHEMA.ROUTINES "
                f"WHERE routine_name = '{name}'",
                max_rows=0,
            )
        else:
            # _DDL_CATEGORIES is fully covered above; a new entry without a
            # branch falls through to here — fail loudly rather than return ""
            #.
            raise ValueError(f"unhandled DDL category: {category}")

        if not resp.rows:
            raise ValueError(f"{category} object not found: {dataset}.{name}")
        ddl = resp.rows[0].get("ddl")
        if not ddl:
            raise ValueError(f"no DDL available for {category} object: {dataset}.{name}")
        return ddl


# Per-source cap before ranking — bounds the catalog scan on a large dataset so
# one source can't crowd out the others or blow up the response. The final
# rank_object_matches result is trimmed to the caller's limit.
_SEARCH_SCAN_CAP = 200


class BigQueryObjectSearchMixin:
    """Implements ``SupportsObjectSearch`` for BigQuery.

    Scans the dataset's ``INFORMATION_SCHEMA.TABLES``, ``COLUMNS`` and
    ``ROUTINES`` for objects whose name matches (case-insensitive substring),
    then defers ranking to the shared dialect-agnostic ``rank_object_matches``.
    BigQuery's ``LIKE`` is case-sensitive, so the scan lowercases both sides
    (``LOWER(name) LIKE LOWER('%query%')``). The scan SQL is the
    dialect-specific part and stays here; the ranking is identical
    across dialects. Search is scoped to the connection's dataset (BigQuery's
    INFORMATION_SCHEMA is per-dataset, not a flat catalog). Relies on
    ``self._dataset`` and ``self.execute(sql)`` like the sibling mixins.

    The matched ``table_type`` maps each TABLES hit to the same category key
    the object list uses (``tables`` / ``views`` / ``matviews`` /
    ``external_tables``); column hits carry ``meta["table"]``.
    """

    _dataset: str

    async def search_objects(self, query: str, limit: int = 50) -> list[DbObject]:
        dataset = self._dataset
        validate_identifier(dataset, "dataset name")
        ds = f"`{dataset}`"
        # BigQuery LIKE is case-sensitive; lowercase both sides so the search
        # is case-insensitive (the literal is lowercased here so the SQL only
        # has to LOWER the column). Single quotes can't appear in the pattern
        # because object identifiers can't contain them.
        pattern = "%" + query.lower().replace("'", "") + "%"

        tables = await self.execute(
            f"SELECT table_name, table_type FROM {ds}.INFORMATION_SCHEMA.TABLES "
            f"WHERE LOWER(table_name) LIKE '{pattern}' "
            f"ORDER BY table_name LIMIT {_SEARCH_SCAN_CAP}",
            max_rows=0,
        )
        columns = await self.execute(
            f"SELECT column_name, table_name FROM {ds}.INFORMATION_SCHEMA.COLUMNS "
            f"WHERE LOWER(column_name) LIKE '{pattern}' "
            f"ORDER BY column_name LIMIT {_SEARCH_SCAN_CAP}",
            max_rows=0,
        )
        routines = await self.execute(
            f"SELECT routine_name, routine_type FROM {ds}.INFORMATION_SCHEMA.ROUTINES "
            f"WHERE LOWER(routine_name) LIKE '{pattern}' "
            f"ORDER BY routine_name LIMIT {_SEARCH_SCAN_CAP}",
            max_rows=0,
        )

        hits: list[DbObject] = []
        for r in tables.rows:
            tt = r.get("table_type") or "BASE TABLE"
            cat = _SEARCH_CATEGORY_BY_TABLE_TYPE.get(tt, "tables")
            hits.append(DbObject(r["table_name"], cat, namespace=dataset, native_type=tt))
        for r in columns.rows:
            hits.append(DbObject(
                r["column_name"], "columns", namespace=dataset,
                native_type="COLUMN", meta={"table": r["table_name"]},
            ))
        for r in routines.rows:
            hits.append(DbObject(
                r["routine_name"], "routines", namespace=dataset,
                native_type=r.get("routine_type") or "ROUTINE",
            ))

        return rank_object_matches(query, hits)[:limit]


# INFORMATION_SCHEMA.TABLES.table_type → object-list category key, so a search
# hit lands in the same category the navigator tree uses. Anything not listed
# (e.g. an unexpected table_type) falls back to "tables".
_SEARCH_CATEGORY_BY_TABLE_TYPE = {
    "BASE TABLE": "tables",
    "VIEW": "views",
    "MATERIALIZED VIEW": "matviews",
    "EXTERNAL": "external_tables",
}
