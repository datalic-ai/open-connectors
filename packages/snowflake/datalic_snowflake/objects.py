"""Snowflake object catalog — `SupportsObjectList` for Snowflake.

Snowflake's catalog diverges far enough from the ANSI SQL base that it
declares its OWN taxonomy here rather than opting into the shared SQL-family
mixin. On top of the relational shapes (databases, schemas, tables, views,
materialized views) Snowflake adds warehouse-native object types — secure
views, streams, tasks, stages, file formats, pipes — plus account-level roles
and warehouses. All dialect SQL lives in this repo: the listing uses
Snowflake ``SHOW`` commands, which return a uniform ``"name"`` column across
every object type, so no live-DB column guessing is needed.

An unknown category passed to :meth:`list_objects` raises ``ValueError``
rather than returning a misleading empty list.
"""

from __future__ import annotations

from datalic_db_core import DbObject, ObjectCategory, rank_object_matches
from datalic_db_core.security import quote_identifier, validate_identifier


# Ordered as the navigator tree should render them. Account-level categories
# (databases, roles, warehouses) ignore the namespace arg; schema-scoped ones
# default to the connection's schema when omitted.
_CATEGORIES: list[ObjectCategory] = [
    ObjectCategory("databases", "Databases", "database", has_ddl=False, has_children=True, native_term="DATABASE"),
    ObjectCategory("schemas", "Schemas", "folder", has_ddl=False, has_children=True, native_term="SCHEMA"),
    ObjectCategory("tables", "Tables", "table", has_ddl=True, has_children=True, native_term="TABLE"),
    ObjectCategory("views", "Views", "eye", has_ddl=True, has_children=True, native_term="VIEW"),
    ObjectCategory("matviews", "Materialized views", "layers", has_ddl=True, has_children=True, native_term="MATERIALIZED VIEW"),
    ObjectCategory("secure_views", "Secure views", "shield", has_ddl=True, has_children=True, native_term="SECURE VIEW"),
    ObjectCategory("streams", "Streams", "git-branch", has_ddl=True, has_children=False, native_term="STREAM"),
    ObjectCategory("tasks", "Tasks", "clock", has_ddl=True, has_children=False, native_term="TASK"),
    ObjectCategory("stages", "Stages", "package", has_ddl=False, has_children=False, native_term="STAGE"),
    ObjectCategory("file_formats", "File formats", "file-text", has_ddl=True, has_children=False, native_term="FILE FORMAT"),
    ObjectCategory("pipes", "Pipes", "git-merge", has_ddl=True, has_children=False, native_term="PIPE"),
    ObjectCategory("sequences", "Sequences", "hash", has_ddl=True, has_children=False, native_term="SEQUENCE"),
    ObjectCategory("functions", "Functions", "function", has_ddl=True, has_children=False, native_term="FUNCTION"),
    ObjectCategory("procedures", "Procedures", "function", has_ddl=True, has_children=False, native_term="PROCEDURE"),
    ObjectCategory("roles", "Roles", "users", has_ddl=False, has_children=False, native_term="ROLE"),
    ObjectCategory("warehouses", "Warehouses", "server", has_ddl=False, has_children=False, native_term="WAREHOUSE"),
]

_CATEGORY_KEYS = frozenset(c.key for c in _CATEGORIES)

# The SHOW command per schema-scoped category (the part after "SHOW"). These
# are scoped to a schema with "IN SCHEMA <db.>schema". Their native_type label
# is the category's ObjectCategory.native_term.
_SCHEMA_SCOPED_SHOW: dict[str, tuple[str, str]] = {
    "tables": ("SHOW TERSE TABLES", "TABLE"),
    "views": ("SHOW VIEWS", "VIEW"),
    "matviews": ("SHOW MATERIALIZED VIEWS", "MATERIALIZED VIEW"),
    "streams": ("SHOW STREAMS", "STREAM"),
    "tasks": ("SHOW TERSE TASKS", "TASK"),
    "stages": ("SHOW STAGES", "STAGE"),
    "file_formats": ("SHOW FILE FORMATS", "FILE FORMAT"),
    "pipes": ("SHOW PIPES", "PIPE"),
    "sequences": ("SHOW SEQUENCES", "SEQUENCE"),
    "functions": ("SHOW USER FUNCTIONS", "FUNCTION"),
    "procedures": ("SHOW PROCEDURES", "PROCEDURE"),
}


class SnowflakeObjectListMixin:
    """Implements ``SupportsObjectList`` for Snowflake.

    Relies on the host connector providing ``self._conn`` (a sync Snowflake
    connection whose ``.cursor()`` runs SQL) and ``self._schema`` (the default
    schema), exactly like the sibling mixins. Uses ``SHOW`` commands so each
    category returns a uniform ``"name"`` column without inspecting live-DB
    column shapes.
    """

    _schema: str

    async def list_object_categories(self) -> list[ObjectCategory]:
        return list(_CATEGORIES)

    async def list_objects(
        self, category: str, namespace: str | None = None
    ) -> list[DbObject]:
        if category not in _CATEGORY_KEYS:
            raise ValueError(f"unknown object category: {category}")

        # Account-level categories ignore namespace; the rest scope to a schema
        # defaulting to the connection's schema.
        if category == "databases":
            rows = await self._show_rows("SHOW DATABASES")
            return [DbObject(r["name"], "databases", native_type="DATABASE") for r in rows]

        if category == "roles":
            rows = await self._show_rows("SHOW ROLES")
            return [DbObject(r["name"], "roles", native_type="ROLE") for r in rows]

        if category == "warehouses":
            rows = await self._show_rows("SHOW WAREHOUSES")
            return [DbObject(r["name"], "warehouses", native_type="WAREHOUSE") for r in rows]

        schema = namespace or self._schema
        validate_identifier(schema, "schema name")

        if category == "schemas":
            rows = await self._show_rows("SHOW SCHEMAS")
            return [DbObject(r["name"], "schemas", native_type="SCHEMA") for r in rows]

        if category == "secure_views":
            # Snowflake has no "SHOW SECURE VIEWS" — filter SHOW VIEWS rows whose
            # is_secure column is truthy.
            rows = await self._show_rows(
                f"SHOW VIEWS IN SCHEMA {quote_identifier(schema)}"
            )
            return [
                DbObject(r["name"], "secure_views", namespace=schema, native_type="SECURE VIEW")
                for r in rows
                if _is_truthy(r.get("is_secure"))
            ]

        if category in _SCHEMA_SCOPED_SHOW:
            verb, native = _SCHEMA_SCOPED_SHOW[category]
            rows = await self._show_rows(
                f"{verb} IN SCHEMA {quote_identifier(schema)}"
            )
            return [
                DbObject(r["name"], category, namespace=schema, native_type=native)
                for r in rows
            ]

        # Every key in _CATEGORY_KEYS is handled above; reaching here means a
        # category was added to the list without a branch — fail loudly.
        raise ValueError(f"unhandled object category: {category}")

    async def _show_rows(self, sql: str) -> list[dict]:
        """Run a Snowflake ``SHOW`` command, returning rows as name-keyed dicts.

        SHOW commands expose a lowercase ``name`` column (plus others such as
        ``is_secure``). Snowflake's driver returns the column names as-is, so we
        key on ``name`` directly.
        """
        if getattr(self, "_conn", None) is None:
            await self.connect()  # type: ignore[attr-defined]

        from datalic_snowflake.connector import _run_sync

        def _run() -> list[dict]:
            cur = self._conn.cursor()  # type: ignore[attr-defined]
            try:
                cur.execute(sql)
                rows = cur.fetchall()
                columns = [desc[0] for desc in cur.description] if cur.description else []
                return [dict(zip(columns, r)) for r in rows]
            finally:
                cur.close()

        return await _run_sync(_run)


def _is_truthy(value: object) -> bool:
    """Interpret a Snowflake SHOW boolean column (true/'true'/'Y'/1)."""
    if isinstance(value, bool):
        return value
    if isinstance(value, str):
        return value.strip().lower() in ("true", "t", "y", "yes", "1")
    if isinstance(value, (int, float)):
        return value != 0
    return False


# Categories whose definition text get_object_ddl can render via Snowflake's
# GET_DDL function, mapped to the GET_DDL object-type argument. Every key here is
# has_ddl=True in _CATEGORIES; the has_ddl=False categories (databases, schemas,
# stages, roles, warehouses) are deliberately absent and raise ValueError.
# Secure views and materialized views are both rendered by GET_DDL('VIEW', …) —
# Snowflake returns the SECURE / MATERIALIZED keyword inside the emitted CREATE.
_DDL_GET_DDL_TYPE: dict[str, str] = {
    "tables": "TABLE",
    "views": "VIEW",
    "matviews": "VIEW",
    "secure_views": "VIEW",
    "streams": "STREAM",
    "tasks": "TASK",
    "file_formats": "FILE_FORMAT",
    "pipes": "PIPE",
    "sequences": "SEQUENCE",
    "functions": "FUNCTION",
    "procedures": "PROCEDURE",
}

# Pin: this must stay exactly the has_ddl=True subset of _CATEGORIES, so the UI's
# has_ddl flag never offers a DDL button the connector then refuses to honor.
_DDL_CATEGORIES = frozenset(_DDL_GET_DDL_TYPE)


class SnowflakeObjectDDLMixin:
    """Implements ``SupportsObjectDDL`` for Snowflake.

    Uses Snowflake's authoritative ``GET_DDL(<type>, <qualified_name>)`` function
    so the rendered text matches what the server itself would emit. Tables
    delegate to the host connector's existing ``get_ddl``; every other DDL-capable
    category maps to a ``GET_DDL`` object type via :data:`_DDL_GET_DDL_TYPE`. All
    dialect SQL stays here. Relies on ``self._conn`` / ``self._schema``
    like the sibling mixins.
    """

    _schema: str

    async def get_object_ddl(
        self, name: str, category: str, namespace: str | None = None
    ) -> str:
        # Reject non-DDL / unknown categories before issuing any query.
        if category not in _DDL_CATEGORIES:
            raise ValueError(f"no DDL for object category: {category}")

        schema = namespace or self._schema
        validate_identifier(name, "object name")
        validate_identifier(schema, "schema name")

        # Tables reuse the existing table-DDL path so there is one source of truth.
        if category == "tables":
            return await self.get_ddl(name, schema)  # type: ignore[attr-defined]

        get_ddl_type = _DDL_GET_DDL_TYPE[category]
        qualified = f"{schema}.{name}"
        sql = f"SELECT GET_DDL('{get_ddl_type}', '{qualified}')"
        rows = await self._object_ddl_rows(sql)
        ddl = rows[0][0] if rows and rows[0] else None
        if not ddl:
            raise ValueError(f"{category} object not found: {schema}.{name}")
        return ddl

    async def _object_ddl_rows(self, sql: str) -> list[tuple]:
        """Run a single Snowflake query, returning raw fetched rows."""
        if getattr(self, "_conn", None) is None:
            await self.connect()  # type: ignore[attr-defined]

        from datalic_snowflake.connector import _run_sync

        def _run() -> list[tuple]:
            cur = self._conn.cursor()  # type: ignore[attr-defined]
            try:
                cur.execute(sql)
                return cur.fetchall()
            finally:
                cur.close()

        return await _run_sync(_run)


# Per-source cap before ranking — bounds the catalog scan on a large schema so
# one source can't crowd out the others or blow up the response. The final
# rank_object_matches result is trimmed to the caller's limit.
_SEARCH_SCAN_CAP = 200


class SnowflakeObjectSearchMixin:
    """Implements ``SupportsObjectSearch`` for Snowflake.

    Scans ``INFORMATION_SCHEMA`` for tables, views, columns, routines
    (functions/procedures), and sequences whose name matches (case-insensitive
    substring via Snowflake ``ILIKE``), scoped to the connection's database, then
    defers ranking to the shared dialect-agnostic ``rank_object_matches``. The
    ``ILIKE`` scan SQL is the dialect-specific part and stays here;
    the ranking is identical across dialects. Relies on ``self._conn`` like the
    sibling mixins.
    """

    _schema: str

    async def search_objects(self, query: str, limit: int = 50) -> list[DbObject]:
        pattern = f"%{query}%"

        tables = await self._search_rows(
            "SELECT TABLE_NAME AS NAME, TABLE_SCHEMA AS NS, TABLE_TYPE AS TT "
            "FROM INFORMATION_SCHEMA.TABLES "
            "WHERE TABLE_SCHEMA <> 'INFORMATION_SCHEMA' AND TABLE_NAME ILIKE %s "
            "ORDER BY TABLE_NAME LIMIT %s",
            [pattern, _SEARCH_SCAN_CAP],
        )
        columns = await self._search_rows(
            "SELECT COLUMN_NAME AS NAME, TABLE_SCHEMA AS NS, TABLE_NAME AS TBL "
            "FROM INFORMATION_SCHEMA.COLUMNS "
            "WHERE TABLE_SCHEMA <> 'INFORMATION_SCHEMA' AND COLUMN_NAME ILIKE %s "
            "ORDER BY COLUMN_NAME LIMIT %s",
            [pattern, _SEARCH_SCAN_CAP],
        )
        routines = await self._search_rows(
            "SELECT ROUTINE_NAME AS NAME, ROUTINE_SCHEMA AS NS, ROUTINE_TYPE AS RT "
            "FROM INFORMATION_SCHEMA.ROUTINES "
            "WHERE ROUTINE_SCHEMA <> 'INFORMATION_SCHEMA' AND ROUTINE_NAME ILIKE %s "
            "ORDER BY ROUTINE_NAME LIMIT %s",
            [pattern, _SEARCH_SCAN_CAP],
        )
        sequences = await self._search_rows(
            "SELECT SEQUENCE_NAME AS NAME, SEQUENCE_SCHEMA AS NS "
            "FROM INFORMATION_SCHEMA.SEQUENCES "
            "WHERE SEQUENCE_SCHEMA <> 'INFORMATION_SCHEMA' AND SEQUENCE_NAME ILIKE %s "
            "ORDER BY SEQUENCE_NAME LIMIT %s",
            [pattern, _SEARCH_SCAN_CAP],
        )

        hits: list[DbObject] = []
        for r in tables:
            tt = (r.get("TT") or "").upper()
            cat = "views" if "VIEW" in tt else "tables"
            hits.append(DbObject(r["NAME"], cat, namespace=r.get("NS"), native_type=tt))
        for r in columns:
            hits.append(DbObject(r["NAME"], "columns", namespace=r.get("NS"),
                                 native_type="COLUMN", meta={"table": r.get("TBL")}))
        for r in routines:
            rt = (r.get("RT") or "").upper()
            cat = "procedures" if rt == "PROCEDURE" else "functions"
            hits.append(DbObject(r["NAME"], cat, namespace=r.get("NS"),
                                 native_type=cat[:-1].upper()))
        for r in sequences:
            hits.append(DbObject(r["NAME"], "sequences", namespace=r.get("NS"),
                                 native_type="SEQUENCE"))

        return rank_object_matches(query, hits)[:limit]

    async def _search_rows(self, sql: str, params: list) -> list[dict]:
        """Run one INFORMATION_SCHEMA scan, returning name-keyed dicts."""
        if getattr(self, "_conn", None) is None:
            await self.connect()  # type: ignore[attr-defined]

        from datalic_snowflake.connector import _run_sync

        def _run() -> list[dict]:
            cur = self._conn.cursor()  # type: ignore[attr-defined]
            try:
                cur.execute(sql, params)
                rows = cur.fetchall()
                cols = [desc[0] for desc in cur.description] if cur.description else []
                return [dict(zip(cols, r)) for r in rows]
            finally:
                cur.close()

        return await _run_sync(_run)
