"""SQL Server object catalog — the connector's own `SupportsObjectList` impl.

Declares SQL Server's real object taxonomy (schemas, tables, views, stored
procedures, functions, triggers, sequences, indexes, synonyms, user-defined
types, and security principals) and lists the objects in each. SQL Server's
taxonomy diverges from generic SQL — synonyms and security principals
(logins / users / roles) have no portable equivalent — so this declares its
own category list directly rather than inheriting a shared SQL base. All
dialect SQL (``sys.*`` catalog views, ``[bracket]`` quoting) lives here, never
in the cross-dialect engine.

The category set is data the UI renders verbatim. An unknown category passed
to :meth:`list_objects` raises ``ValueError`` rather than returning a
misleading empty list.
"""

from __future__ import annotations

from typing import Any

from datalic_db_core import DbObject, ObjectCategory, rank_object_matches
from datalic_db_core.security import validate_identifier


# Ordered as the navigator tree should render them. ``schemas``, ``triggers``,
# ``types`` and ``roles`` are database-wide (they ignore the namespace arg); the
# rest scope to a schema (defaulting to the connection's schema when omitted).
_CATEGORIES: list[ObjectCategory] = [
    ObjectCategory("schemas", "Schemas", "folder", has_ddl=False, has_children=True, native_term="SCHEMA"),
    ObjectCategory("tables", "Tables", "table", has_ddl=True, has_children=True, native_term="BASE TABLE"),
    ObjectCategory("views", "Views", "eye", has_ddl=True, has_children=True, native_term="VIEW"),
    ObjectCategory("procedures", "Stored procedures", "function", has_ddl=True, has_children=False, native_term="PROCEDURE"),
    ObjectCategory("functions", "Functions", "function", has_ddl=True, has_children=False, native_term="FUNCTION"),
    ObjectCategory("triggers", "Triggers", "zap", has_ddl=True, has_children=False, native_term="TRIGGER"),
    ObjectCategory("sequences", "Sequences", "hash", has_ddl=True, has_children=False, native_term="SEQUENCE"),
    ObjectCategory("indexes", "Indexes", "list-tree", has_ddl=False, has_children=False, native_term="INDEX"),
    ObjectCategory("synonyms", "Synonyms", "link", has_ddl=False, has_children=False, native_term="SYNONYM"),
    ObjectCategory("types", "Types", "braces", has_ddl=False, has_children=False, native_term="TYPE"),
    ObjectCategory("roles", "Logins, users & roles", "users", has_ddl=False, has_children=False, native_term="PRINCIPAL"),
]

_CATEGORY_KEYS = frozenset(c.key for c in _CATEGORIES)

# sys.database_principals.type -> a human native-type label for the hint chip.
_PRINCIPAL_TYPE = {
    "R": "ROLE",
    "S": "SQL_USER",
    "U": "WINDOWS_USER",
}


class SqlServerObjectListMixin:
    """Implements ``SupportsObjectList`` for SQL Server.

    Relies on the host connector providing ``self._execute_stats_query``
    (runs a SQL string, returns ``list[dict]``) and ``self._schema`` (the
    default schema), exactly like the sibling mixins.
    """

    _schema: str

    async def _execute_stats_query(
        self, query: str, params: list | None = None
    ) -> list[dict[str, Any]]:  # pragma: no cover - provided by the connector
        ...

    async def list_object_categories(self) -> list[ObjectCategory]:
        return list(_CATEGORIES)

    async def list_objects(
        self, category: str, namespace: str | None = None
    ) -> list[DbObject]:
        if category not in _CATEGORY_KEYS:
            raise ValueError(f"unknown object category: {category}")

        # Schema-scoped categories default to the connection's schema; the
        # database-wide ones (schemas/triggers/types/roles) ignore it. The
        # schema is interpolated into a WHERE comparison (= 'name'), so it's
        # validated as an identifier first and the quote chars in the SQL are
        # literal single quotes around a name value, not bracket quoting.
        schema = namespace or self._schema
        validate_identifier(schema, "schema name")

        if category == "schemas":
            # Skip the engine's internal schemas and the fixed db_* role
            # schemas SQL Server creates for every database.
            rows = await self._execute_stats_query(
                "SELECT name FROM sys.schemas "
                "WHERE name NOT IN ('sys', 'INFORMATION_SCHEMA') "
                "AND name NOT LIKE 'db[_]%' "
                "ORDER BY name"
            )
            return [DbObject(r["name"], "schemas", native_type="SCHEMA") for r in rows]

        if category == "tables":
            rows = await self._execute_stats_query(
                "SELECT t.name FROM sys.tables t "
                "JOIN sys.schemas s ON s.schema_id = t.schema_id "
                f"WHERE s.name = '{schema}' ORDER BY t.name"
            )
            return [
                DbObject(r["name"], "tables", namespace=schema, native_type="BASE TABLE")
                for r in rows
            ]

        if category == "views":
            rows = await self._execute_stats_query(
                "SELECT v.name FROM sys.views v "
                "JOIN sys.schemas s ON s.schema_id = v.schema_id "
                f"WHERE s.name = '{schema}' ORDER BY v.name"
            )
            return [
                DbObject(r["name"], "views", namespace=schema, native_type="VIEW")
                for r in rows
            ]

        if category == "procedures":
            rows = await self._execute_stats_query(
                "SELECT p.name FROM sys.procedures p "
                "JOIN sys.schemas s ON s.schema_id = p.schema_id "
                f"WHERE s.name = '{schema}' ORDER BY p.name"
            )
            return [
                DbObject(r["name"], "procedures", namespace=schema, native_type="PROCEDURE")
                for r in rows
            ]

        if category == "functions":
            # FN scalar, IF inline-table, TF multi-statement-table, FS/FT CLR.
            rows = await self._execute_stats_query(
                "SELECT o.name FROM sys.objects o "
                "JOIN sys.schemas s ON s.schema_id = o.schema_id "
                "WHERE o.type IN ('FN', 'IF', 'TF', 'FS', 'FT') "
                f"AND s.name = '{schema}' ORDER BY o.name"
            )
            return [
                DbObject(r["name"], "functions", namespace=schema, native_type="FUNCTION")
                for r in rows
            ]

        if category == "triggers":
            # Database-wide; carry the parent object name so the tree can show
            # which table/view each trigger fires on.
            rows = await self._execute_stats_query(
                "SELECT tr.name AS name, OBJECT_NAME(tr.parent_id) AS parent "
                "FROM sys.triggers tr WHERE tr.is_ms_shipped = 0 "
                "ORDER BY tr.name"
            )
            return [
                DbObject(
                    r["name"], "triggers", native_type="TRIGGER",
                    meta={"table": r["parent"]} if r.get("parent") else {},
                )
                for r in rows
            ]

        if category == "sequences":
            rows = await self._execute_stats_query(
                "SELECT sq.name FROM sys.sequences sq "
                "JOIN sys.schemas s ON s.schema_id = sq.schema_id "
                f"WHERE s.name = '{schema}' ORDER BY sq.name"
            )
            return [
                DbObject(r["name"], "sequences", namespace=schema, native_type="SEQUENCE")
                for r in rows
            ]

        if category == "indexes":
            rows = await self._execute_stats_query(
                "SELECT i.name AS name, t.name AS tbl FROM sys.indexes i "
                "JOIN sys.tables t ON t.object_id = i.object_id "
                "JOIN sys.schemas s ON s.schema_id = t.schema_id "
                f"WHERE s.name = '{schema}' AND i.name IS NOT NULL "
                "ORDER BY i.name"
            )
            return [
                DbObject(
                    r["name"], "indexes", namespace=schema, native_type="INDEX",
                    meta={"table": r["tbl"]},
                )
                for r in rows
            ]

        if category == "synonyms":
            rows = await self._execute_stats_query(
                "SELECT sy.name FROM sys.synonyms sy "
                "JOIN sys.schemas s ON s.schema_id = sy.schema_id "
                f"WHERE s.name = '{schema}' ORDER BY sy.name"
            )
            return [
                DbObject(r["name"], "synonyms", namespace=schema, native_type="SYNONYM")
                for r in rows
            ]

        if category == "types":
            # User-defined types only — the built-in scalar types are noise here.
            rows = await self._execute_stats_query(
                "SELECT name FROM sys.types WHERE is_user_defined = 1 ORDER BY name"
            )
            return [
                DbObject(r["name"], "types", native_type="TYPE") for r in rows
            ]

        if category == "roles":
            # Database roles + SQL/Windows users; exclude the fixed roles and
            # the built-in db_* principals so only user-defined ones show.
            rows = await self._execute_stats_query(
                "SELECT name, type FROM sys.database_principals "
                "WHERE type IN ('R', 'S', 'U') AND is_fixed_role = 0 "
                "AND name NOT LIKE 'db[_]%' ORDER BY name"
            )
            return [
                DbObject(
                    r["name"], "roles",
                    native_type=_PRINCIPAL_TYPE.get(r.get("type"), "PRINCIPAL"),
                )
                for r in rows
            ]

        # Every key in _CATEGORY_KEYS is handled above; reaching here means a
        # category was added to the list without a branch — fail loudly.
        raise ValueError(f"unhandled object category: {category}")


# Categories whose CREATE/definition text get_object_ddl can render. Tables get
# their DDL composed from describe_table + indexes via the connector's existing
# get_ddl (a table has no OBJECT_DEFINITION). The rest are programmable modules
# whose source SQL Server keeps verbatim and returns via OBJECT_DEFINITION.
# Anything outside this set (indexes, synonyms, types, roles, schemas) raises
# ValueError — the category's ObjectCategory.has_ddl is False to match.
_DDL_CATEGORIES = frozenset(
    {"tables", "views", "procedures", "functions", "triggers", "sequences"}
)

# Categories backed by OBJECT_DEFINITION — programmable modules whose source is
# stored verbatim (also reachable as sys.sql_modules.definition). Sequences are
# in _DDL_CATEGORIES but composed, not module-backed, so they're handled
# separately below.
_OBJECT_DEFINITION_CATEGORIES = frozenset(
    {"views", "procedures", "functions", "triggers"}
)


class SqlServerObjectDDLMixin:
    """Implements ``SupportsObjectDDL`` for SQL Server.

    Views, stored procedures, scalar/table functions and triggers are
    programmable modules: SQL Server stores their source text verbatim, so the
    server's own ``OBJECT_DEFINITION(OBJECT_ID(N'schema.name'))`` returns the
    exact CREATE the object was defined with (equivalently
    ``sys.sql_modules.definition`` joined to ``sys.objects``). A table has no
    OBJECT_DEFINITION, so tables delegate to the connector's existing
    ``get_ddl`` (which reconstructs CREATE TABLE from describe_table + indexes).
    Sequences are composed from ``sys.sequences`` metadata since they too have
    no module text. All dialect SQL and ``[bracket]`` quoting stay here.

    Relies on the host connector providing ``self._execute_stats_query`` (runs a
    SQL string with optional positional params, returns ``list[dict]``),
    ``self._schema`` (the default schema) and ``self.get_ddl`` (table DDL),
    exactly like the sibling mixins.
    """

    _schema: str

    async def _execute_stats_query(
        self, query: str, params: list | None = None
    ) -> list[dict[str, Any]]:  # pragma: no cover - provided by the connector
        ...

    async def get_ddl(  # pragma: no cover - provided by the connector
        self, table: str, schema: str | None = None
    ) -> str:
        ...

    async def get_object_ddl(
        self, name: str, category: str, namespace: str | None = None
    ) -> str:
        # Reject unknown / non-DDL categories before touching the DB so a
        # role/synonym/index click never silently runs a catalog query.
        if category not in _DDL_CATEGORIES:
            raise ValueError(f"no DDL for object category: {category}")

        schema = namespace or self._schema
        validate_identifier(name, "object name")
        validate_identifier(schema, "schema name")

        if category == "tables":
            return await self.get_ddl(name, schema)

        if category in _OBJECT_DEFINITION_CATEGORIES:
            # OBJECT_DEFINITION resolves the module by its schema-qualified name
            # and returns its source verbatim. The qualifier is passed as a bound
            # parameter (validated as an identifier above), not interpolated, so
            # the dialect string is the bracket-free 'schema.name' OBJECT_ID
            # accepts. A name SQL Server doesn't know → OBJECT_ID is NULL →
            # OBJECT_DEFINITION is NULL: raise rather than return an empty CREATE.
            rows = await self._execute_stats_query(
                "SELECT OBJECT_DEFINITION(OBJECT_ID(?)) AS definition",
                [f"{schema}.{name}"],
            )
            definition = rows[0].get("definition") if rows else None
            if not definition:
                raise ValueError(f"{category[:-1]} not found: {schema}.{name}")
            return definition

        if category == "sequences":
            # Sequences have no module text; compose CREATE SEQUENCE from the
            # catalog. system_type_name carries the user-facing type spelling.
            rows = await self._execute_stats_query(
                "SELECT t.name AS data_type, sq.start_value, sq.increment, "
                "sq.minimum_value, sq.maximum_value, sq.is_cycling "
                "FROM sys.sequences sq "
                "JOIN sys.schemas s ON s.schema_id = sq.schema_id "
                "JOIN sys.types t ON t.user_type_id = sq.user_type_id "
                f"WHERE s.name = '{schema}' AND sq.name = '{name}'"
            )
            if not rows:
                raise ValueError(f"sequence not found: {schema}.{name}")
            r = rows[0]
            cycle = "\n    CYCLE" if r.get("is_cycling") else "\n    NO CYCLE"
            return (
                f"CREATE SEQUENCE [{schema}].[{name}]\n"
                f"    AS {r['data_type']}\n"
                f"    START WITH {r['start_value']}\n"
                f"    INCREMENT BY {r['increment']}\n"
                f"    MINVALUE {r['minimum_value']} MAXVALUE {r['maximum_value']}"
                f"{cycle};"
            )

        # _DDL_CATEGORIES is fully covered above; a new entry without a branch
        # falls through to here — fail loudly rather than return "".
        raise ValueError(f"unhandled DDL category: {category}")


# Per-source cap before ranking — bounds the catalog scan on a large database so
# one source can't crowd out the others or blow up the response. The final
# rank_object_matches result is trimmed to the caller's limit.
_SEARCH_SCAN_CAP = 200


class SqlServerObjectSearchMixin:
    """Implements ``SupportsObjectSearch`` for SQL Server.

    Scans the ``sys.*`` catalogs for tables, views, stored procedures,
    functions, sequences, and columns whose name matches (LIKE is
    case-insensitive under SQL Server's default collation), each capped per
    source, then defers ranking to the shared dialect-agnostic
    ``rank_object_matches``. The LIKE scan SQL is the dialect-specific part and
    stays here; the ranking is identical across dialects. Relies on
    ``self._execute_stats_query`` like the sibling mixins.
    """

    async def _execute_stats_query(
        self, query: str, params: list | None = None
    ) -> list[dict[str, Any]]:  # pragma: no cover - provided by the connector
        ...

    async def search_objects(self, query: str, limit: int = 50) -> list[DbObject]:
        pattern = f"%{query}%"

        # Tables and views in one pass off sys.objects so the category split
        # comes from the object type, not two near-identical queries.
        tables = await self._execute_stats_query(
            "SELECT TOP (?) o.name AS name, s.name AS ns, o.type AS tt "
            "FROM sys.objects o "
            "JOIN sys.schemas s ON s.schema_id = o.schema_id "
            "WHERE o.type IN ('U', 'V') AND o.name LIKE ? "
            "ORDER BY o.name",
            [_SEARCH_SCAN_CAP, pattern],
        )
        procs = await self._execute_stats_query(
            "SELECT TOP (?) o.name AS name, s.name AS ns, o.type AS tt "
            "FROM sys.objects o "
            "JOIN sys.schemas s ON s.schema_id = o.schema_id "
            "WHERE o.type IN ('P', 'FN', 'IF', 'TF', 'FS', 'FT') "
            "AND o.name LIKE ? ORDER BY o.name",
            [_SEARCH_SCAN_CAP, pattern],
        )
        sequences = await self._execute_stats_query(
            "SELECT TOP (?) sq.name AS name, s.name AS ns FROM sys.sequences sq "
            "JOIN sys.schemas s ON s.schema_id = sq.schema_id "
            "WHERE sq.name LIKE ? ORDER BY sq.name",
            [_SEARCH_SCAN_CAP, pattern],
        )
        columns = await self._execute_stats_query(
            "SELECT TOP (?) c.name AS name, s.name AS ns, o.name AS tbl "
            "FROM sys.columns c "
            "JOIN sys.objects o ON o.object_id = c.object_id "
            "JOIN sys.schemas s ON s.schema_id = o.schema_id "
            "WHERE o.type IN ('U', 'V') AND c.name LIKE ? "
            "ORDER BY c.name",
            [_SEARCH_SCAN_CAP, pattern],
        )

        hits: list[DbObject] = []
        for r in tables:
            cat = "views" if r["tt"] == "V" else "tables"
            native = "VIEW" if r["tt"] == "V" else "BASE TABLE"
            hits.append(DbObject(r["name"], cat, namespace=r["ns"], native_type=native))
        for r in procs:
            cat = "procedures" if r["tt"] == "P" else "functions"
            native = "PROCEDURE" if r["tt"] == "P" else "FUNCTION"
            hits.append(DbObject(r["name"], cat, namespace=r["ns"], native_type=native))
        for r in sequences:
            hits.append(DbObject(r["name"], "sequences", namespace=r["ns"],
                                 native_type="SEQUENCE"))
        for r in columns:
            hits.append(DbObject(r["name"], "columns", namespace=r["ns"],
                                 native_type="COLUMN", meta={"table": r["tbl"]}))

        return rank_object_matches(query, hits)[:limit]
