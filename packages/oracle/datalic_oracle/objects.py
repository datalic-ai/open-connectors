"""Oracle object catalog — `SupportsObjectList` for Oracle.

Oracle's data dictionary diverges far enough from the ANSI SQL base that it
declares its OWN taxonomy here rather than opting into the shared SQL-family
mixin. On top of the relational shapes (schemas, tables, views, materialized
views) Oracle adds PL/SQL program units — packages, standalone procedures and
functions, triggers — plus sequences, synonyms, indexes, object types,
database links, and account-level roles. All dialect SQL lives in this repo: every listing reads an Oracle ``ALL_*`` / ``DBA_*`` / ``USER_*`` data
dictionary view, scoped to an owner where the category is schema-relative.

Oracle stores unquoted identifiers folded to upper case, so the namespace
(schema == owner) is upper-cased before it is interpolated and the dictionary
views are filtered on the upper-case ``OWNER`` / ``SEQUENCE_OWNER`` column.

An unknown category passed to :meth:`list_objects` raises ``ValueError``
rather than returning a misleading empty list.
"""

from __future__ import annotations

import logging
from typing import Any

from datalic_db_core import DbObject, ObjectCategory, rank_object_matches
from datalic_db_core.security import validate_identifier

logger = logging.getLogger(__name__)


# Ordered as the navigator tree should render them. ``schemas``, ``db_links``
# and ``roles`` are account/instance-wide and ignore the namespace arg; every
# other category scopes to an owner (defaulting to the connection's schema when
# the namespace is omitted).
_CATEGORIES: list[ObjectCategory] = [
    ObjectCategory("schemas", "Schemas", "folder", has_ddl=False, has_children=True, native_term="SCHEMA"),
    ObjectCategory("tables", "Tables", "table", has_ddl=True, has_children=True, native_term="TABLE"),
    ObjectCategory("views", "Views", "eye", has_ddl=True, has_children=True, native_term="VIEW"),
    ObjectCategory("matviews", "Materialized views", "layers", has_ddl=True, has_children=True, native_term="MATERIALIZED VIEW"),
    ObjectCategory("packages", "Packages", "package", has_ddl=True, has_children=False, native_term="PACKAGE"),
    ObjectCategory("procedures", "Procedures", "function", has_ddl=True, has_children=False, native_term="PROCEDURE"),
    ObjectCategory("functions", "Functions", "function", has_ddl=True, has_children=False, native_term="FUNCTION"),
    ObjectCategory("triggers", "Triggers", "zap", has_ddl=True, has_children=False, native_term="TRIGGER"),
    ObjectCategory("sequences", "Sequences", "hash", has_ddl=True, has_children=False, native_term="SEQUENCE"),
    ObjectCategory("synonyms", "Synonyms", "link", has_ddl=False, has_children=False, native_term="SYNONYM"),
    ObjectCategory("indexes", "Indexes", "list-tree", has_ddl=False, has_children=False, native_term="INDEX"),
    ObjectCategory("types", "Types", "braces", has_ddl=False, has_children=False, native_term="TYPE"),
    ObjectCategory("db_links", "Database links", "share-2", has_ddl=False, has_children=False, native_term="DATABASE LINK"),
    ObjectCategory("roles", "Roles", "users", has_ddl=False, has_children=False, native_term="ROLE"),
]

_CATEGORY_KEYS = frozenset(c.key for c in _CATEGORIES)


class OracleObjectListMixin:
    """Implements ``SupportsObjectList`` for Oracle.

    Relies on the host connector providing ``self._schema`` (the default
    owner, already upper-cased) and ``self._execute_stats_query`` (runs a SQL
    string and returns ``list[dict]`` keyed by the cursor's column names),
    exactly like the sibling stats mixins. Every catalog query aliases its
    projected columns to upper-case names because oracledb returns column keys
    folded to upper case.
    """

    _schema: str

    async def list_object_categories(self) -> list[ObjectCategory]:
        return list(_CATEGORIES)

    async def list_objects(
        self, category: str, namespace: str | None = None
    ) -> list[DbObject]:
        if category not in _CATEGORY_KEYS:
            raise ValueError(f"unknown object category: {category}")

        # Instance-wide categories ignore the namespace.
        if category == "schemas":
            # Skip Oracle-maintained accounts (SYS, SYSTEM, DBSNMP, …); the
            # ORACLE_MAINTAINED column exists on 12.1+ — filter on it directly.
            rows = await self._run(
                "SELECT username AS NAME FROM all_users "
                "WHERE oracle_maintained = 'N' ORDER BY username"
            )
            return [DbObject(r["NAME"], "schemas", native_type="SCHEMA") for r in rows]

        if category == "db_links":
            rows = await self._run(
                "SELECT db_link AS NAME FROM all_db_links ORDER BY db_link"
            )
            return [DbObject(r["NAME"], "db_links", native_type="DATABASE LINK") for r in rows]

        if category == "roles":
            # DBA_ROLES requires the SELECT_CATALOG_ROLE / DBA privilege; when
            # it isn't granted, fall back to the roles granted to the current
            # user (USER_ROLE_PRIVS), which every account can read.
            try:
                rows = await self._run(
                    "SELECT role AS NAME FROM dba_roles ORDER BY role"
                )
            except Exception as e:
                logger.warning(
                    "[oracle.objects] DBA_ROLES unavailable (likely no "
                    "SELECT_CATALOG_ROLE/DBA grant); falling back to "
                    "USER_ROLE_PRIVS: %s", e, exc_info=True,
                )
                rows = await self._run(
                    "SELECT granted_role AS NAME FROM user_role_privs "
                    "ORDER BY granted_role"
                )
            return [DbObject(r["NAME"], "roles", native_type="ROLE") for r in rows]

        # Schema-scoped categories below. Oracle folds unquoted identifiers to
        # upper case, so match the dictionary's OWNER column on the upper-cased
        # namespace — validate first so a hostile namespace can't be injected.
        schema = (namespace or self._schema)
        validate_identifier(schema, "schema name")
        schema = schema.upper()

        if category == "tables":
            rows = await self._run(
                f"SELECT table_name AS NAME FROM all_tables "
                f"WHERE owner = '{schema}' ORDER BY table_name"
            )
            return [
                DbObject(r["NAME"], "tables", namespace=schema, native_type="TABLE")
                for r in rows
            ]

        if category == "views":
            rows = await self._run(
                f"SELECT view_name AS NAME FROM all_views "
                f"WHERE owner = '{schema}' ORDER BY view_name"
            )
            return [
                DbObject(r["NAME"], "views", namespace=schema, native_type="VIEW")
                for r in rows
            ]

        if category == "matviews":
            rows = await self._run(
                f"SELECT mview_name AS NAME FROM all_mviews "
                f"WHERE owner = '{schema}' ORDER BY mview_name"
            )
            return [
                DbObject(r["NAME"], "matviews", namespace=schema, native_type="MATERIALIZED VIEW")
                for r in rows
            ]

        if category in ("packages", "procedures", "functions"):
            object_type = {
                "packages": "PACKAGE",
                "procedures": "PROCEDURE",
                "functions": "FUNCTION",
            }[category]
            rows = await self._run(
                f"SELECT object_name AS NAME FROM all_objects "
                f"WHERE owner = '{schema}' AND object_type = '{object_type}' "
                f"ORDER BY object_name"
            )
            return [
                DbObject(r["NAME"], category, namespace=schema, native_type=object_type)
                for r in rows
            ]

        if category == "triggers":
            rows = await self._run(
                f"SELECT trigger_name AS NAME FROM all_triggers "
                f"WHERE owner = '{schema}' ORDER BY trigger_name"
            )
            return [
                DbObject(r["NAME"], "triggers", namespace=schema, native_type="TRIGGER")
                for r in rows
            ]

        if category == "sequences":
            # Sequences scope on SEQUENCE_OWNER, not OWNER.
            rows = await self._run(
                f"SELECT sequence_name AS NAME FROM all_sequences "
                f"WHERE sequence_owner = '{schema}' ORDER BY sequence_name"
            )
            return [
                DbObject(r["NAME"], "sequences", namespace=schema, native_type="SEQUENCE")
                for r in rows
            ]

        if category == "synonyms":
            rows = await self._run(
                f"SELECT synonym_name AS NAME FROM all_synonyms "
                f"WHERE owner = '{schema}' ORDER BY synonym_name"
            )
            return [
                DbObject(r["NAME"], "synonyms", namespace=schema, native_type="SYNONYM")
                for r in rows
            ]

        if category == "indexes":
            rows = await self._run(
                f"SELECT index_name AS NAME, table_name AS TBL FROM all_indexes "
                f"WHERE owner = '{schema}' ORDER BY index_name"
            )
            return [
                DbObject(
                    r["NAME"], "indexes", namespace=schema, native_type="INDEX",
                    meta={"table": r["TBL"]},
                )
                for r in rows
            ]

        if category == "types":
            rows = await self._run(
                f"SELECT type_name AS NAME FROM all_types "
                f"WHERE owner = '{schema}' ORDER BY type_name"
            )
            return [
                DbObject(r["NAME"], "types", namespace=schema, native_type="TYPE")
                for r in rows
            ]

        # Every key in _CATEGORY_KEYS is handled above; reaching here means a
        # category was added to the list without a branch — fail loudly.
        raise ValueError(f"unhandled object category: {category}")

    async def _run(self, query: str) -> list[dict[str, Any]]:
        """Run a catalog query via the connector's stats-query runner."""
        if getattr(self, "_pool", None) is None:
            await self.connect()  # type: ignore[attr-defined]
        return await self._execute_stats_query(query)  # type: ignore[attr-defined]


# Categories whose CREATE/definition text get_object_ddl can render via
# DBMS_METADATA.GET_DDL. Anything outside this set (schemas, synonyms, indexes,
# types, db_links, roles) raises ValueError — these match the categories whose
# ObjectCategory.has_ddl is True in _CATEGORIES above. Each maps to the object
# type token DBMS_METADATA.GET_DDL expects as its first argument.
_DDL_OBJECT_TYPES: dict[str, str] = {
    "tables": "TABLE",
    "views": "VIEW",
    "matviews": "MATERIALIZED_VIEW",
    "functions": "FUNCTION",
    "procedures": "PROCEDURE",
    "triggers": "TRIGGER",
    "sequences": "SEQUENCE",
    "packages": "PACKAGE",
}


class OracleObjectDDLMixin:
    """Implements ``SupportsObjectDDL`` for Oracle.

    Oracle exposes a single native DDL renderer for every object type:
    ``DBMS_METADATA.GET_DDL('<OBJECT_TYPE>', name, owner)`` returns a CLOB with
    the full ``CREATE`` statement the server itself would emit, so there is no
    per-category SQL composition the way Postgres needs — only the object-type
    token differs by category. All dialect SQL stays here. Relies on
    ``self._schema`` (the default owner, upper-cased) and
    ``self._execute_stats_query`` like the sibling mixins.

    Oracle folds unquoted identifiers to upper case, so the object name and the
    owner are upper-cased before they are bound. A category Oracle has no DDL
    for (or doesn't recognize) raises ``ValueError`` before any query runs; a missing object (empty/absent CLOB) raises ``ValueError`` too,
    rather than returning an empty string.
    """

    _schema: str

    async def get_object_ddl(
        self, name: str, category: str, namespace: str | None = None
    ) -> str:
        object_type = _DDL_OBJECT_TYPES.get(category)
        if object_type is None:
            raise ValueError(f"no DDL for object category: {category}")

        owner = namespace or self._schema
        validate_identifier(name, "object name")
        validate_identifier(owner, "schema name")
        name = name.upper()
        owner = owner.upper()

        rows = await self._run_ddl(
            "SELECT DBMS_METADATA.GET_DDL(:object_type, :name, :owner) AS DDL "
            "FROM DUAL",
            {"object_type": object_type, "name": name, "owner": owner},
        )
        ddl = rows[0]["DDL"] if rows else None
        if not ddl:
            raise ValueError(f"{category[:-1]} not found: {owner}.{name}")
        # GET_DDL returns a CLOB; oracledb may hand it back as an LOB object the
        # driver streams on read or as a plain str — coerce either to str.
        return str(ddl)

    async def _run_ddl(
        self, query: str, params: dict[str, Any]
    ) -> list[dict[str, Any]]:
        """Run a parameterized DDL query via the connector's stats runner."""
        if getattr(self, "_pool", None) is None:
            await self.connect()  # type: ignore[attr-defined]
        return await self._execute_stats_query(query, params)  # type: ignore[attr-defined]


# Per-source cap before ranking — bounds the catalog scan on a large schema so
# one source (objects vs. columns) can't crowd out the other or blow up the
# response. The final rank_object_matches result is trimmed to the caller's
# limit.
_SEARCH_SCAN_CAP = 200

# ALL_OBJECTS object_type tokens we surface, mapped to the ObjectCategory.key
# the list mixin already uses, so a search hit lands on the same navigator node.
_SEARCH_OBJECT_TYPES: dict[str, str] = {
    "TABLE": "tables",
    "VIEW": "views",
    "MATERIALIZED VIEW": "matviews",
    "PACKAGE": "packages",
    "PROCEDURE": "procedures",
    "FUNCTION": "functions",
    "TRIGGER": "triggers",
    "SEQUENCE": "sequences",
    "SYNONYM": "synonyms",
    "INDEX": "indexes",
    "TYPE": "types",
}


class OracleObjectSearchMixin:
    """Implements ``SupportsObjectSearch`` for Oracle.

    Scans ``ALL_OBJECTS`` (the schema's program units, relations, sequences,
    indexes, types, …) and ``ALL_TAB_COLUMNS`` (column names) for a
    case-insensitive name match, then defers ranking to the shared
    dialect-agnostic ``rank_object_matches``. The match is scoped to the
    connection's owner so the palette searches the user's own schema.

    Oracle stores unquoted identifiers folded to upper case, so the scan matches
    ``UPPER(name) LIKE UPPER(:pattern)``; the LIKE scan SQL is the
    dialect-specific part and stays here. Relies on ``self._schema``
    / ``self._execute_stats_query`` like the sibling mixins.
    """

    _schema: str

    async def search_objects(self, query: str, limit: int = 50) -> list[DbObject]:
        owner = self._schema.upper()
        pattern = f"%{query}%"

        objects = await self._run_search(
            "SELECT * FROM ("
            "  SELECT object_name AS NAME, object_type AS OBJ_TYPE "
            "  FROM all_objects "
            "  WHERE owner = :owner "
            "  AND object_type IN ("
            "    'TABLE', 'VIEW', 'MATERIALIZED VIEW', 'PACKAGE', 'PROCEDURE', "
            "    'FUNCTION', 'TRIGGER', 'SEQUENCE', 'SYNONYM', 'INDEX', 'TYPE'"
            "  ) "
            "  AND UPPER(object_name) LIKE UPPER(:pattern) "
            "  ORDER BY object_name"
            f") WHERE ROWNUM <= {_SEARCH_SCAN_CAP}",
            {"owner": owner, "pattern": pattern},
        )
        columns = await self._run_search(
            "SELECT * FROM ("
            "  SELECT column_name AS NAME, table_name AS TBL "
            "  FROM all_tab_columns "
            "  WHERE owner = :owner "
            "  AND UPPER(column_name) LIKE UPPER(:pattern) "
            "  ORDER BY column_name"
            f") WHERE ROWNUM <= {_SEARCH_SCAN_CAP}",
            {"owner": owner, "pattern": pattern},
        )

        hits: list[DbObject] = []
        for r in objects:
            obj_type = r["OBJ_TYPE"]
            category = _SEARCH_OBJECT_TYPES.get(obj_type)
            if category is None:
                # The IN-list above is the only source of object types; an
                # unexpected token means the catalog returned a type we didn't
                # ask for — skip it rather than mislabel the hit.
                continue
            hits.append(
                DbObject(r["NAME"], category, namespace=owner, native_type=obj_type)
            )
        for r in columns:
            hits.append(
                DbObject(
                    r["NAME"], "columns", namespace=owner, native_type="COLUMN",
                    meta={"table": r["TBL"]},
                )
            )

        return rank_object_matches(query, hits)[:limit]

    async def _run_search(
        self, query: str, params: dict[str, Any]
    ) -> list[dict[str, Any]]:
        """Run a parameterized search query via the connector's stats runner."""
        if getattr(self, "_pool", None) is None:
            await self.connect()  # type: ignore[attr-defined]
        return await self._execute_stats_query(query, params)  # type: ignore[attr-defined]
