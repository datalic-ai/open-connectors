"""PostgreSQL object catalog — the reference `SupportsObjectList` impl.

Declares Postgres's real object taxonomy (schemas, tables, views,
materialized views, functions, procedures, triggers, sequences, indexes,
types/domains, extensions, foreign tables, roles) and lists the objects in
each. All dialect SQL lives here, never in the cross-dialect engine.

The category set is data the UI renders verbatim — a Mongo/Neo4j/Elasticsearch
connector returns an entirely different set from its own repo. An unknown
category passed to :meth:`list_objects` raises ``ValueError`` rather
than returning a misleading empty list.
"""

from __future__ import annotations

from datalic_db_core import DbObject, ObjectCategory, rank_object_matches
from datalic_db_core.security import quote_identifier, validate_identifier


# Ordered as the navigator tree should render them. Cluster/database-wide
# categories (schemas, extensions, roles) ignore the namespace arg; the rest
# scope to a schema (defaulting to the connection's schema when omitted).
_CATEGORIES: list[ObjectCategory] = [
    ObjectCategory("schemas", "Schemas", "folder", has_ddl=False, has_children=True, native_term="SCHEMA"),
    ObjectCategory("tables", "Tables", "table", has_ddl=True, has_children=True, native_term="BASE TABLE"),
    ObjectCategory("views", "Views", "eye", has_ddl=True, has_children=True, native_term="VIEW"),
    ObjectCategory("matviews", "Materialized views", "layers", has_ddl=True, has_children=True, native_term="MATERIALIZED VIEW"),
    ObjectCategory("functions", "Functions", "function", has_ddl=True, has_children=False, native_term="FUNCTION"),
    ObjectCategory("procedures", "Procedures", "function", has_ddl=True, has_children=False, native_term="PROCEDURE"),
    ObjectCategory("triggers", "Triggers", "zap", has_ddl=True, has_children=False, native_term="TRIGGER"),
    ObjectCategory("sequences", "Sequences", "hash", has_ddl=True, has_children=False, native_term="SEQUENCE"),
    ObjectCategory("indexes", "Indexes", "list-tree", has_ddl=False, has_children=False, native_term="INDEX"),
    ObjectCategory("types", "Types & domains", "braces", has_ddl=False, has_children=False, native_term="TYPE"),
    ObjectCategory("foreign_tables", "Foreign tables", "share-2", has_ddl=False, has_children=True, native_term="FOREIGN TABLE"),
    ObjectCategory("extensions", "Extensions", "puzzle", has_ddl=False, has_children=False, native_term="EXTENSION"),
    ObjectCategory("roles", "Roles", "users", has_ddl=False, has_children=False, native_term="ROLE"),
]

_CATEGORY_KEYS = frozenset(c.key for c in _CATEGORIES)


class PostgresObjectListMixin:
    """Implements ``SupportsObjectList`` for PostgreSQL.

    Relies on the host connector providing ``self._pool`` (asyncpg) and
    ``self._schema`` (the default schema), exactly like the other mixins.
    """

    _schema: str

    async def list_object_categories(self) -> list[ObjectCategory]:
        return list(_CATEGORIES)

    async def list_objects(
        self, category: str, namespace: str | None = None
    ) -> list[DbObject]:
        if category not in _CATEGORY_KEYS:
            raise ValueError(f"unknown object category: {category}")

        # Schema-scoped categories default to the connection's schema; the
        # cluster-wide ones (schemas/extensions/roles) ignore it.
        schema = namespace or self._schema

        async with self._pool.acquire() as conn:
            if category == "schemas":
                rows = await conn.fetch(
                    "SELECT schema_name FROM information_schema.schemata "
                    "WHERE schema_name NOT LIKE 'pg_%' "
                    "AND schema_name <> 'information_schema' "
                    "ORDER BY schema_name"
                )
                return [DbObject(r["schema_name"], "schemas", native_type="SCHEMA") for r in rows]

            if category in ("tables", "views"):
                table_type = "BASE TABLE" if category == "tables" else "VIEW"
                rows = await conn.fetch(
                    "SELECT table_name FROM information_schema.tables "
                    "WHERE table_schema = $1 AND table_type = $2 ORDER BY table_name",
                    schema, table_type,
                )
                return [
                    DbObject(r["table_name"], category, namespace=schema, native_type=table_type)
                    for r in rows
                ]

            if category == "matviews":
                rows = await conn.fetch(
                    "SELECT matviewname FROM pg_matviews WHERE schemaname = $1 "
                    "ORDER BY matviewname",
                    schema,
                )
                return [
                    DbObject(r["matviewname"], "matviews", namespace=schema, native_type="MATERIALIZED VIEW")
                    for r in rows
                ]

            if category in ("functions", "procedures"):
                kind = "f" if category == "functions" else "p"
                rows = await conn.fetch(
                    "SELECT p.proname, pg_get_function_identity_arguments(p.oid) AS args "
                    "FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace "
                    "WHERE n.nspname = $1 AND p.prokind = $2 ORDER BY p.proname",
                    schema, kind,
                )
                native = "FUNCTION" if category == "functions" else "PROCEDURE"
                return [
                    DbObject(
                        r["proname"], category, namespace=schema, native_type=native,
                        meta={"arguments": r["args"]} if r["args"] else {},
                    )
                    for r in rows
                ]

            if category == "triggers":
                rows = await conn.fetch(
                    "SELECT DISTINCT trigger_name, event_object_table "
                    "FROM information_schema.triggers WHERE trigger_schema = $1 "
                    "ORDER BY trigger_name",
                    schema,
                )
                return [
                    DbObject(
                        r["trigger_name"], "triggers", namespace=schema, native_type="TRIGGER",
                        meta={"table": r["event_object_table"]},
                    )
                    for r in rows
                ]

            if category == "sequences":
                rows = await conn.fetch(
                    "SELECT sequence_name FROM information_schema.sequences "
                    "WHERE sequence_schema = $1 ORDER BY sequence_name",
                    schema,
                )
                return [
                    DbObject(r["sequence_name"], "sequences", namespace=schema, native_type="SEQUENCE")
                    for r in rows
                ]

            if category == "indexes":
                rows = await conn.fetch(
                    "SELECT indexname, tablename FROM pg_indexes WHERE schemaname = $1 "
                    "ORDER BY indexname",
                    schema,
                )
                return [
                    DbObject(
                        r["indexname"], "indexes", namespace=schema, native_type="INDEX",
                        meta={"table": r["tablename"]},
                    )
                    for r in rows
                ]

            if category == "types":
                # User-defined types: composite (c), enum (e), domain (d), range (r).
                rows = await conn.fetch(
                    "SELECT t.typname, t.typtype FROM pg_type t "
                    "JOIN pg_namespace n ON n.oid = t.typnamespace "
                    "WHERE n.nspname = $1 AND t.typtype IN ('c','e','d','r') "
                    "AND NOT EXISTS (SELECT 1 FROM pg_class c WHERE c.reltype = t.oid AND c.relkind <> 'c') "
                    "ORDER BY t.typname",
                    schema,
                )
                _kind = {"c": "COMPOSITE", "e": "ENUM", "d": "DOMAIN", "r": "RANGE"}
                return [
                    DbObject(
                        r["typname"], "types", namespace=schema,
                        native_type=_kind.get(r["typtype"], "TYPE"),
                    )
                    for r in rows
                ]

            if category == "foreign_tables":
                rows = await conn.fetch(
                    "SELECT foreign_table_name FROM information_schema.foreign_tables "
                    "WHERE foreign_table_schema = $1 ORDER BY foreign_table_name",
                    schema,
                )
                return [
                    DbObject(r["foreign_table_name"], "foreign_tables", namespace=schema, native_type="FOREIGN TABLE")
                    for r in rows
                ]

            if category == "extensions":
                rows = await conn.fetch(
                    "SELECT extname, extversion FROM pg_extension ORDER BY extname"
                )
                return [
                    DbObject(r["extname"], "extensions", native_type="EXTENSION",
                             meta={"version": r["extversion"]})
                    for r in rows
                ]

            if category == "roles":
                rows = await conn.fetch(
                    "SELECT rolname, rolsuper FROM pg_roles "
                    "WHERE rolname NOT LIKE 'pg_%' ORDER BY rolname"
                )
                return [
                    DbObject(r["rolname"], "roles", native_type="ROLE",
                             meta={"superuser": r["rolsuper"]})
                    for r in rows
                ]

        # Every key in _CATEGORY_KEYS is handled above; reaching here means a
        # category was added to the list without a branch — fail loudly.
        raise ValueError(f"unhandled object category: {category}")


# Categories whose CREATE/definition text get_object_ddl can render. Anything
# outside this set (indexes, types, extensions, roles, foreign_tables, schemas)
# raises ValueError — the category's ObjectCategory.has_ddl is False to match.
_DDL_CATEGORIES = frozenset(
    {"tables", "views", "matviews", "functions", "procedures", "triggers", "sequences"}
)


class PostgresObjectDDLMixin:
    """Implements ``SupportsObjectDDL`` for PostgreSQL.

    Uses Postgres's own definition functions (``pg_get_viewdef``,
    ``pg_get_functiondef``, ``pg_get_triggerdef``) so the rendered text matches
    what the server itself would emit, then wraps the bits that those functions
    return bare (a view body, a sequence's parameters) in a ``CREATE`` header.
    Tables delegate to the existing ``get_ddl``. All dialect SQL stays here. Relies on ``self._pool`` / ``self._schema`` like the sibling
    mixins; ``self.get_ddl`` comes from the host connector.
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
            return await self.get_ddl(name, schema)

        async with self._pool.acquire() as conn:
            if category in ("views", "matviews"):
                relkind = "v" if category == "views" else "m"
                row = await conn.fetchrow(
                    "SELECT pg_get_viewdef(c.oid, true) AS body "
                    "FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
                    "WHERE n.nspname = $1 AND c.relname = $2 AND c.relkind = $3",
                    schema, name, relkind,
                )
                if not row:
                    raise ValueError(f"{category[:-1]} not found: {schema}.{name}")
                header = (
                    "CREATE OR REPLACE VIEW" if category == "views"
                    else "CREATE MATERIALIZED VIEW"
                )
                return f"{header} {qualified} AS\n{row['body']}"

            if category in ("functions", "procedures"):
                prokind = "f" if category == "functions" else "p"
                rows = await conn.fetch(
                    "SELECT pg_get_functiondef(p.oid) AS def "
                    "FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace "
                    "WHERE n.nspname = $1 AND p.proname = $2 AND p.prokind = $3 "
                    "ORDER BY p.oid",
                    schema, name, prokind,
                )
                if not rows:
                    raise ValueError(f"{category[:-1]} not found: {schema}.{name}")
                # A name can be overloaded — emit every signature's definition.
                return "\n\n".join(r["def"] for r in rows)

            if category == "triggers":
                row = await conn.fetchrow(
                    "SELECT pg_get_triggerdef(t.oid) AS def FROM pg_trigger t "
                    "JOIN pg_class c ON c.oid = t.tgrelid "
                    "JOIN pg_namespace n ON n.oid = c.relnamespace "
                    "WHERE n.nspname = $1 AND t.tgname = $2 AND NOT t.tgisinternal",
                    schema, name,
                )
                if not row:
                    raise ValueError(f"trigger not found: {schema}.{name}")
                return f"{row['def']};"

            if category == "sequences":
                row = await conn.fetchrow(
                    "SELECT data_type, start_value, minimum_value, maximum_value, "
                    "       increment, cycle_option "
                    "FROM information_schema.sequences "
                    "WHERE sequence_schema = $1 AND sequence_name = $2",
                    schema, name,
                )
                if not row:
                    raise ValueError(f"sequence not found: {schema}.{name}")
                cycle = "\n    CYCLE" if row["cycle_option"] == "YES" else ""
                return (
                    f"CREATE SEQUENCE {qualified}\n"
                    f"    AS {row['data_type']}\n"
                    f"    START WITH {row['start_value']}\n"
                    f"    INCREMENT BY {row['increment']}\n"
                    f"    MINVALUE {row['minimum_value']} MAXVALUE {row['maximum_value']}"
                    f"{cycle};"
                )

        # _DDL_CATEGORIES is fully covered above; a new entry without a branch
        # falls through to here — fail loudly rather than return "".
        raise ValueError(f"unhandled DDL category: {category}")


# Per-source cap before ranking — bounds the catalog scan on a large schema so
# one source can't crowd out the others or blow up the response. The final
# rank_object_matches result is trimmed to the caller's limit.
_SEARCH_SCAN_CAP = 200

# User/system schemas the search ignores — the Postgres internal catalogs.
_SEARCH_SKIP_SCHEMAS = ("pg_catalog", "information_schema")


class PostgresObjectSearchMixin:
    """Implements ``SupportsObjectSearch`` for PostgreSQL.

    Scans the catalogs for tables, views, materialized views, columns,
    functions, procedures, and sequences whose name matches (case-insensitive
    substring), then defers ranking to the shared dialect-agnostic
    ``rank_object_matches``. The ``ILIKE`` scan SQL is the dialect-specific part
    and stays here; the ranking is identical across dialects.
    Relies on ``self._pool`` like the sibling mixins.
    """

    async def search_objects(self, query: str, limit: int = 50) -> list[DbObject]:
        pattern = f"%{query}%"
        async with self._pool.acquire() as conn:
            tables = await conn.fetch(
                "SELECT table_name AS name, table_schema AS ns, table_type AS tt "
                "FROM information_schema.tables "
                "WHERE table_schema NOT IN ('pg_catalog', 'information_schema') "
                "AND table_name ILIKE $1 ORDER BY table_name LIMIT $2",
                pattern, _SEARCH_SCAN_CAP,
            )
            matviews = await conn.fetch(
                "SELECT matviewname AS name, schemaname AS ns FROM pg_matviews "
                "WHERE matviewname ILIKE $1 ORDER BY matviewname LIMIT $2",
                pattern, _SEARCH_SCAN_CAP,
            )
            columns = await conn.fetch(
                "SELECT column_name AS name, table_schema AS ns, table_name AS tbl "
                "FROM information_schema.columns "
                "WHERE table_schema NOT IN ('pg_catalog', 'information_schema') "
                "AND column_name ILIKE $1 ORDER BY column_name LIMIT $2",
                pattern, _SEARCH_SCAN_CAP,
            )
            procs = await conn.fetch(
                "SELECT p.proname AS name, n.nspname AS ns, p.prokind AS kind "
                "FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace "
                "WHERE n.nspname NOT IN ('pg_catalog', 'information_schema') "
                "AND p.prokind IN ('f', 'p') AND p.proname ILIKE $1 "
                "ORDER BY p.proname LIMIT $2",
                pattern, _SEARCH_SCAN_CAP,
            )
            sequences = await conn.fetch(
                "SELECT sequence_name AS name, sequence_schema AS ns "
                "FROM information_schema.sequences WHERE sequence_name ILIKE $1 "
                "ORDER BY sequence_name LIMIT $2",
                pattern, _SEARCH_SCAN_CAP,
            )

        hits: list[DbObject] = []
        for r in tables:
            cat = "views" if r["tt"] == "VIEW" else (
                "foreign_tables" if r["tt"] == "FOREIGN" else "tables")
            hits.append(DbObject(r["name"], cat, namespace=r["ns"], native_type=r["tt"]))
        for r in matviews:
            hits.append(DbObject(r["name"], "matviews", namespace=r["ns"],
                                 native_type="MATERIALIZED VIEW"))
        for r in columns:
            hits.append(DbObject(r["name"], "columns", namespace=r["ns"],
                                 native_type="COLUMN", meta={"table": r["tbl"]}))
        for r in procs:
            cat = "functions" if r["kind"] == "f" else "procedures"
            hits.append(DbObject(r["name"], cat, namespace=r["ns"],
                                 native_type=cat[:-1].upper()))
        for r in sequences:
            hits.append(DbObject(r["name"], "sequences", namespace=r["ns"],
                                 native_type="SEQUENCE"))

        return rank_object_matches(query, hits)[:limit]
