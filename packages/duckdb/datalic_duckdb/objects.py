"""DuckDB object catalog — ``SupportsObjectList`` via the shared SQL base.

Declares DuckDB's real object taxonomy (schemas, tables, views, sequences,
functions/macros, indexes, types) and lists the objects in each. The shared
:class:`~datalic_db_core.sql_object_list.BaseSQLObjectListMixin` supplies the
protocol shape (ordered category list, unknown-category guard, and
the per-category dispatch) plus the ANSI ``information_schema`` listing
handlers for the genuinely-standard categories (schemas, tables, views).

Everything else is dialect-specific and stays in this repo. DuckDB's
``information_schema.sequences`` is incomplete, and DuckDB has no ANSI route
to its macros/functions, indexes, or user-defined types — those come from
DuckDB's own catalog functions (``duckdb_sequences()``, ``duckdb_functions()``,
``duckdb_indexes()``, ``duckdb_types()``), whose column names were verified
against a live in-memory DuckDB.
"""

from __future__ import annotations

from typing import Awaitable, Callable

from datalic_db_core.objects import DbObject, ObjectCategory, rank_object_matches
from datalic_db_core.sql_object_list import (
    CAT_INDEXES,
    CAT_SCHEMAS,
    CAT_SEQUENCES,
    CAT_TABLES,
    CAT_VIEWS,
    BaseSQLObjectListMixin,
)

# DuckDB lumps scalar/aggregate/table functions and SQL macros into one
# catalog function (duckdb_functions), so the navigator shows them as a single
# "Functions & macros" node. We reuse the shared "functions" key (so the UI
# icon/category contract stays consistent across SQL dialects) but give it a
# DuckDB-accurate label and native term.
_CAT_FUNCTIONS = ObjectCategory(
    "functions", "Functions & macros", "function",
    has_ddl=True, has_children=False, native_term="MACRO",
)

# User-defined types (enums, structs, …). No DDL rendering yet — the node is
# informational, matching has_ddl=False.
_CAT_TYPES = ObjectCategory(
    "types", "Types", "braces",
    has_ddl=False, has_children=False, native_term="TYPE",
)


class DuckDBObjectListMixin(BaseSQLObjectListMixin):
    """Implements ``SupportsObjectList`` for DuckDB.

    Relies on the host connector's ``_execute_stats_query`` /
    ``_get_schema`` hooks (the same ones :class:`BaseSQLColumnStatsMixin`
    uses). Keeps the inherited ANSI handlers for schemas/tables/views and
    overrides the rest with DuckDB's native catalog functions.
    """

    OBJECT_CATEGORIES: list[ObjectCategory] = [
        CAT_SCHEMAS,
        CAT_TABLES,
        CAT_VIEWS,
        CAT_SEQUENCES,
        _CAT_FUNCTIONS,
        CAT_INDEXES,
        _CAT_TYPES,
    ]

    def _object_handlers(
        self,
    ) -> dict[str, Callable[[str], Awaitable[list[DbObject]]]]:
        return {
            **super()._object_handlers(),
            # Override sequences — DuckDB's information_schema.sequences is
            # incomplete; the native catalog function is authoritative.
            "sequences": self._duckdb_list_sequences,
            "functions": self._duckdb_list_functions,
            "indexes": self._duckdb_list_indexes,
            "types": self._duckdb_list_types,
        }

    async def _duckdb_list_sequences(self, schema: str) -> list[DbObject]:
        rows = await self._execute_stats_query(
            "SELECT sequence_name FROM duckdb_sequences() "
            f"WHERE schema_name = '{schema}' ORDER BY sequence_name"
        )
        return [
            DbObject(r["sequence_name"], "sequences", namespace=schema, native_type="SEQUENCE")
            for r in rows
        ]

    async def _duckdb_list_functions(self, schema: str) -> list[DbObject]:
        # internal=false drops DuckDB's hundreds of built-in functions, leaving
        # only user-defined functions/macros. DISTINCT collapses overloads.
        rows = await self._execute_stats_query(
            "SELECT DISTINCT function_name, function_type FROM duckdb_functions() "
            f"WHERE schema_name = '{schema}' AND internal = false "
            "ORDER BY function_name"
        )
        return [
            DbObject(
                r["function_name"], "functions", namespace=schema,
                native_type=(r.get("function_type") or "MACRO"),
            )
            for r in rows
        ]

    async def _duckdb_list_indexes(self, schema: str) -> list[DbObject]:
        rows = await self._execute_stats_query(
            "SELECT index_name, table_name FROM duckdb_indexes() "
            f"WHERE schema_name = '{schema}' ORDER BY index_name"
        )
        return [
            DbObject(
                r["index_name"], "indexes", namespace=schema, native_type="INDEX",
                meta={"table": r["table_name"]} if r.get("table_name") else {},
            )
            for r in rows
        ]

    async def _duckdb_list_types(self, schema: str) -> list[DbObject]:
        # internal=false isolates user-defined types — duckdb_types() otherwise
        # lists every built-in (varchar, bigint, …) across the system/temp/db
        # catalogs. (Verified against a live in-memory DuckDB: the
        # database_name filter does not separate user types from built-ins;
        # internal=false does.)
        rows = await self._execute_stats_query(
            "SELECT DISTINCT type_name FROM duckdb_types() "
            f"WHERE schema_name = '{schema}' AND internal = false "
            "ORDER BY type_name"
        )
        return [
            DbObject(r["type_name"], "types", namespace=schema, native_type="TYPE")
            for r in rows
        ]


# Categories whose CREATE/definition text get_object_ddl can render. These match
# the has_ddl=True ObjectCategory entries above (tables, views, sequences,
# functions/macros). Anything else (schemas, indexes, types) raises ValueError
# before any catalog query — its ObjectCategory.has_ddl is False to match.
_DDL_CATEGORIES = frozenset({"tables", "views", "sequences", "functions"})


class DuckDBObjectDDLMixin:
    """Implements ``SupportsObjectDDL`` for DuckDB.

    DuckDB's catalog functions each carry a ``sql`` column holding the object's
    own CREATE text, so tables and views render straight from
    ``duckdb_tables()`` / ``duckdb_views()`` — no hand-composed column list to
    drift from what the engine actually stored. Sequences are composed from the
    ``duckdb_sequences()`` parameter columns (DuckDB's ``sql`` for a sequence is
    available but composing keeps the START/INCREMENT/MIN/MAX/CYCLE shape
    explicit and dialect-correct). Functions/macros render their
    ``macro_definition``; a name with no macro body (e.g. a built-in) raises.

    Relies on the host connector's ``_execute_stats_query`` (the same hook the
    object-list and column-stats mixins use) and ``self._schema``.
    """

    _schema: str

    _execute_stats_query: Callable[..., Awaitable[list[dict]]]

    async def get_object_ddl(
        self, name: str, category: str, namespace: str | None = None
    ) -> str:
        if category not in _DDL_CATEGORIES:
            raise ValueError(f"no DDL for object category: {category}")

        schema = namespace or self._schema

        if category == "tables":
            rows = await self._execute_stats_query(
                "SELECT sql FROM duckdb_tables() "
                "WHERE schema_name = ? AND table_name = ?",
                [schema, name],
            )
            if not rows:
                raise ValueError(f"table not found: {schema}.{name}")
            return rows[0]["sql"]

        if category == "views":
            rows = await self._execute_stats_query(
                "SELECT sql FROM duckdb_views() "
                "WHERE schema_name = ? AND view_name = ?",
                [schema, name],
            )
            if not rows:
                raise ValueError(f"view not found: {schema}.{name}")
            return rows[0]["sql"]

        if category == "sequences":
            rows = await self._execute_stats_query(
                "SELECT start_value, increment_by, min_value, max_value, cycle "
                "FROM duckdb_sequences() "
                "WHERE schema_name = ? AND sequence_name = ?",
                [schema, name],
            )
            if not rows:
                raise ValueError(f"sequence not found: {schema}.{name}")
            r = rows[0]
            cycle = "\n    CYCLE" if r["cycle"] else ""
            return (
                f'CREATE SEQUENCE "{schema}"."{name}"\n'
                f"    START WITH {r['start_value']}\n"
                f"    INCREMENT BY {r['increment_by']}\n"
                f"    MINVALUE {r['min_value']} MAXVALUE {r['max_value']}"
                f"{cycle};"
            )

        if category == "functions":
            rows = await self._execute_stats_query(
                "SELECT macro_definition, function_type FROM duckdb_functions() "
                "WHERE schema_name = ? AND function_name = ? AND internal = false",
                [schema, name],
            )
            if not rows:
                raise ValueError(f"function not found: {schema}.{name}")
            definition = rows[0].get("macro_definition")
            if not definition:
                # DuckDB renders user-defined objects as macros; a row with no
                # macro_definition is something we can't reconstruct.
                raise ValueError(f"no DDL for function: {schema}.{name}")
            return f'CREATE MACRO "{schema}"."{name}" AS {definition};'

        # _DDL_CATEGORIES is fully covered above; a new entry without a branch
        # falls through to here — fail loudly rather than return "".
        raise ValueError(f"unhandled DDL category: {category}")


# Per-source cap before ranking — bounds each catalog scan on a large database so
# one source can't crowd out the others or blow up the response. The final
# rank_object_matches result is trimmed to the caller's limit.
_SEARCH_SCAN_CAP = 200

# DuckDB internal schemas the search ignores.
_SEARCH_SKIP_SCHEMAS = ("information_schema", "pg_catalog")


class DuckDBObjectSearchMixin:
    """Implements ``SupportsObjectSearch`` for DuckDB.

    Scans ``information_schema.tables``/``columns`` (DuckDB exposes the ANSI
    views) plus ``duckdb_functions()`` / ``duckdb_sequences()`` for names
    matching ``query`` case-insensitively (DuckDB supports ``ILIKE``), caps each
    source, then defers ranking to the shared dialect-agnostic
    ``rank_object_matches``. Relies on the host connector's
    ``_execute_stats_query``.
    """

    _execute_stats_query: Callable[..., Awaitable[list[dict]]]

    async def search_objects(self, query: str, limit: int = 50) -> list[DbObject]:
        pattern = f"%{query}%"

        tables = await self._execute_stats_query(
            "SELECT table_name AS name, table_schema AS ns, table_type AS tt "
            "FROM information_schema.tables "
            "WHERE table_schema NOT IN ('information_schema', 'pg_catalog') "
            "AND table_name ILIKE ? ORDER BY table_name LIMIT ?",
            [pattern, _SEARCH_SCAN_CAP],
        )
        columns = await self._execute_stats_query(
            "SELECT column_name AS name, table_schema AS ns, table_name AS tbl "
            "FROM information_schema.columns "
            "WHERE table_schema NOT IN ('information_schema', 'pg_catalog') "
            "AND column_name ILIKE ? ORDER BY column_name LIMIT ?",
            [pattern, _SEARCH_SCAN_CAP],
        )
        functions = await self._execute_stats_query(
            "SELECT DISTINCT function_name AS name, schema_name AS ns "
            "FROM duckdb_functions() "
            "WHERE schema_name NOT IN ('information_schema', 'pg_catalog') "
            "AND internal = false AND function_name ILIKE ? "
            "ORDER BY function_name LIMIT ?",
            [pattern, _SEARCH_SCAN_CAP],
        )
        sequences = await self._execute_stats_query(
            "SELECT sequence_name AS name, schema_name AS ns "
            "FROM duckdb_sequences() "
            "WHERE schema_name NOT IN ('information_schema', 'pg_catalog') "
            "AND sequence_name ILIKE ? ORDER BY sequence_name LIMIT ?",
            [pattern, _SEARCH_SCAN_CAP],
        )

        hits: list[DbObject] = []
        for r in tables:
            cat = "views" if r["tt"] == "VIEW" else "tables"
            hits.append(
                DbObject(r["name"], cat, namespace=r["ns"], native_type=r["tt"])
            )
        for r in columns:
            hits.append(
                DbObject(
                    r["name"], "columns", namespace=r["ns"],
                    native_type="COLUMN", meta={"table": r["tbl"]},
                )
            )
        for r in functions:
            hits.append(
                DbObject(r["name"], "functions", namespace=r["ns"], native_type="MACRO")
            )
        for r in sequences:
            hits.append(
                DbObject(r["name"], "sequences", namespace=r["ns"], native_type="SEQUENCE")
            )

        return rank_object_matches(query, hits)[:limit]
