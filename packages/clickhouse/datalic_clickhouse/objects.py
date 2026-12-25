"""ClickHouse object catalog — the per-dialect `SupportsObjectList` impl.

Declares ClickHouse's OWN object taxonomy (databases, tables, materialized
views, dictionaries, functions) rather than borrowing a relational SQL base —
ClickHouse's objects don't line up with a generic schema/table/view/sequence
set: there is no schema layer (databases ARE the namespace), tables carry an
engine, materialized views are tables with the ``MaterializedView`` engine,
and dictionaries are a first-class object type with no analogue elsewhere. All
of the catalog SQL queries ClickHouse's ``system`` tables and lives here, never
in the cross-dialect engine.

The category set is data the UI renders verbatim. An unknown category passed to
:meth:`list_objects` raises ``ValueError`` rather than returning a
misleading empty list.
"""

from __future__ import annotations

import logging

from datalic_db_core import DbObject, ObjectCategory, rank_object_matches
from datalic_db_core.security import validate_identifier

logger = logging.getLogger(__name__)


# Ordered as the navigator tree should render them. Databases are the namespace
# layer (ClickHouse has no schema concept); the rest scope to a database
# (defaulting to the connection's database when omitted), except functions which
# are server-global and ignore the namespace arg.
_CATEGORIES: list[ObjectCategory] = [
    ObjectCategory("databases", "Databases", "folder", has_ddl=False, has_children=True, native_term="DATABASE"),
    ObjectCategory("tables", "Tables", "table", has_ddl=True, has_children=True, native_term="TABLE"),
    ObjectCategory("matviews", "Materialized views", "layers", has_ddl=True, has_children=True, native_term="MATERIALIZED VIEW"),
    ObjectCategory("dictionaries", "Dictionaries", "book", has_ddl=True, has_children=False, native_term="DICTIONARY"),
    ObjectCategory("functions", "Functions", "function", has_ddl=True, has_children=False, native_term="FUNCTION"),
]

_CATEGORY_KEYS = frozenset(c.key for c in _CATEGORIES)

# Databases ClickHouse ships internally — hidden from the navigator's database
# list the same way introspect_scope filters them.
_SYSTEM_DBS = frozenset({"system", "information_schema", "INFORMATION_SCHEMA"})


class ClickHouseObjectListMixin:
    """Implements ``SupportsObjectList`` for ClickHouse.

    Relies on the host connector providing ``self._database`` (the default
    database) and ``self._execute_stats_query(sql) -> list[dict]`` (the sync
    clickhouse-driver client wrapped in a thread), exactly like the other
    mixins.
    """

    _database: str

    async def _execute_stats_query(self, query: str, params: list | None = None) -> list[dict]:  # noqa: D401
        ...  # provided by the host connector

    async def list_object_categories(self) -> list[ObjectCategory]:
        return list(_CATEGORIES)

    async def list_objects(
        self, category: str, namespace: str | None = None
    ) -> list[DbObject]:
        if category not in _CATEGORY_KEYS:
            raise ValueError(f"unknown object category: {category}")

        # Database-scoped categories default to the connection's database; the
        # database list and the server-global function list ignore it.
        db = namespace or self._database

        if category == "databases":
            rows = await self._execute_stats_query(
                "SELECT name FROM system.databases ORDER BY name"
            )
            return [
                DbObject(r["name"], "databases", native_type="DATABASE")
                for r in rows
                if r["name"] not in _SYSTEM_DBS
            ]

        if category == "tables":
            validate_identifier(db, "database name")
            rows = await self._execute_stats_query(
                f"SELECT name, engine FROM system.tables "
                f"WHERE database = '{db}' AND engine NOT LIKE '%View' ORDER BY name"
            )
            return [
                DbObject(
                    r["name"], "tables", namespace=db,
                    native_type=r["engine"], meta={"engine": r["engine"]},
                )
                for r in rows
            ]

        if category == "matviews":
            validate_identifier(db, "database name")
            rows = await self._execute_stats_query(
                f"SELECT name, engine FROM system.tables "
                f"WHERE database = '{db}' AND engine = 'MaterializedView' ORDER BY name"
            )
            return [
                DbObject(
                    r["name"], "matviews", namespace=db,
                    native_type="MATERIALIZED VIEW", meta={"engine": r["engine"]},
                )
                for r in rows
            ]

        if category == "dictionaries":
            validate_identifier(db, "database name")
            rows = await self._execute_stats_query(
                f"SELECT name FROM system.dictionaries "
                f"WHERE database = '{db}' ORDER BY name"
            )
            return [
                DbObject(r["name"], "dictionaries", namespace=db, native_type="DICTIONARY")
                for r in rows
            ]

        if category == "functions":
            # User-defined functions only; built-ins (origin = 'System') would
            # swamp the list. Some older ClickHouse builds lack the ``origin``
            # column on system.functions — fall back to listing everything
            # rather than erroring out the navigator node.
            try:
                rows = await self._execute_stats_query(
                    "SELECT name FROM system.functions WHERE origin != 'System' ORDER BY name"
                )
            except Exception as e:
                logger.warning(
                    "[objects] system.functions origin filter failed, "
                    "listing all functions: %s", e, exc_info=True,
                )
                rows = await self._execute_stats_query(
                    "SELECT name FROM system.functions ORDER BY name"
                )
            return [
                DbObject(r["name"], "functions", native_type="FUNCTION")
                for r in rows
            ]

        # Every key in _CATEGORY_KEYS is handled above; reaching here means a
        # category was added to the list without a branch — fail loudly.
        raise ValueError(f"unhandled object category: {category}")


def _backtick_qualified(db: str, name: str) -> str:
    """``db``.``name`` backtick-quoted the way ClickHouse expects.

    ClickHouse quotes identifiers with backticks, not the ANSI double quotes
    the shared ``quote_identifier`` emits — and the cross-dialect engine must
    never compose this. Validate first so a hostile name can't escape
    the backticks.
    """
    validate_identifier(db, "database name")
    validate_identifier(name, "object name")
    return f"`{db}`.`{name}`"


# Categories whose CREATE text get_object_ddl can render — the four ClickHouse
# categories with has_ddl=True. Anything outside this set (databases) raises
# ValueError, matching its ObjectCategory.has_ddl=False.
_DDL_CATEGORIES = frozenset({"tables", "matviews", "dictionaries", "functions"})

# The single-column statement each SHOW CREATE returns. ClickHouse names the
# column ``statement`` for tables/views/dictionaries and ``create_table_query``
# in some builds — read whichever the row carries.
_DDL_STATEMENT_KEYS = ("statement", "create_table_query")


class ClickHouseObjectDDLMixin:
    """Implements ``SupportsObjectDDL`` for ClickHouse.

    Uses ClickHouse's own ``SHOW CREATE`` statements so the rendered text
    matches what the server emits. Tables/materialized views answer to
    ``SHOW CREATE TABLE``, dictionaries to ``SHOW CREATE DICTIONARY``, and
    user-defined functions to ``SHOW CREATE FUNCTION``. All of this dialect SQL
    stays here. Tables delegate to the host connector's existing
    ``get_ddl`` when present so the table path stays identical to the rest of
    the connector. Relies on ``self._database`` and
    ``self._execute_stats_query`` like the sibling mixins.
    """

    _database: str

    async def _execute_stats_query(self, query: str, params: list | None = None) -> list[dict]:  # noqa: D401
        ...  # provided by the host connector

    async def get_object_ddl(
        self, name: str, category: str, namespace: str | None = None
    ) -> str:
        # Reject non-DDL / unknown categories before touching the server.
        if category not in _DDL_CATEGORIES:
            raise ValueError(f"no DDL for object category: {category}")

        db = namespace or self._database

        if category == "tables":
            # Prefer the connector's existing table DDL path when it exposes one,
            # so the table branch matches get_ddl byte-for-byte; fall back to the
            # qualified SHOW CREATE TABLE otherwise.
            get_ddl = getattr(self, "get_ddl", None)
            if get_ddl is not None:
                return await get_ddl(name, db)
            qualified = _backtick_qualified(db, name)
            rows = await self._execute_stats_query(f"SHOW CREATE TABLE {qualified}")
            return _first_statement(rows, "table", db, name)

        qualified = _backtick_qualified(db, name)

        if category == "matviews":
            # A materialized view is a table in ClickHouse's catalog, so its
            # CREATE comes from SHOW CREATE TABLE — the emitted statement is the
            # CREATE MATERIALIZED VIEW text.
            rows = await self._execute_stats_query(f"SHOW CREATE TABLE {qualified}")
            return _first_statement(rows, "materialized view", db, name)

        if category == "dictionaries":
            rows = await self._execute_stats_query(f"SHOW CREATE DICTIONARY {qualified}")
            return _first_statement(rows, "dictionary", db, name)

        if category == "functions":
            # User-defined functions are server-global — ClickHouse rejects a
            # database-qualified name here, so SHOW CREATE FUNCTION takes the
            # bare name.
            validate_identifier(name, "object name")
            rows = await self._execute_stats_query(f"SHOW CREATE FUNCTION `{name}`")
            return _first_statement(rows, "function", db, name)

        # _DDL_CATEGORIES is fully covered above; a new entry without a branch
        # falls through here — fail loudly rather than return "".
        raise ValueError(f"unhandled DDL category: {category}")


def _first_statement(rows: list[dict], kind: str, db: str, name: str) -> str:
    """Pull the CREATE text out of a one-row SHOW CREATE result, or raise.

    ClickHouse returns a single row with the statement under ``statement`` (or
    ``create_table_query`` on some builds). An empty result means the object
    doesn't exist — raise ValueError rather than return "".
    """
    if not rows:
        raise ValueError(f"{kind} not found: {db}.{name}")
    row = rows[0]
    for key in _DDL_STATEMENT_KEYS:
        if row.get(key):
            return row[key]
    # Single-column results sometimes arrive under whatever alias the driver
    # produced — fall back to the sole value rather than silently dropping it.
    values = [v for v in row.values() if v]
    if values:
        return values[0]
    raise ValueError(f"{kind} not found: {db}.{name}")


# Per-source cap before ranking — bounds the catalog scan on a large database so
# one source can't crowd out the others or blow up the response. The final
# rank_object_matches result is trimmed to the caller's limit.
_SEARCH_SCAN_CAP = 200


class ClickHouseObjectSearchMixin:
    """Implements ``SupportsObjectSearch`` for ClickHouse.

    Scans ClickHouse's ``system.tables`` / ``system.columns`` for names that
    match (case-insensitive substring via ``ILIKE``), scoped to the
    connection's database and excluding the internal databases, then defers
    ranking to the shared dialect-agnostic ``rank_object_matches``. Tables whose
    engine ends in ``View`` map to the ``matviews`` category, the rest to
    ``tables``; column hits carry their owning table in ``meta["table"]``. The
    ``ILIKE`` scan SQL is the dialect-specific part and stays here.
    Relies on ``self._database`` / ``self._execute_stats_query`` like the
    sibling mixins.
    """

    _database: str

    async def _execute_stats_query(self, query: str, params: list | None = None) -> list[dict]:  # noqa: D401
        ...  # provided by the host connector

    async def search_objects(self, query: str, limit: int = 50) -> list[DbObject]:
        db = self._database
        validate_identifier(db, "database name")
        # ClickHouse's ILIKE wants the wildcards in the pattern; escaping the
        # query's own % / _ isn't done here (matches the sibling SQL connectors).
        pattern = query.replace("'", "''")

        tables = await self._execute_stats_query(
            f"SELECT name, database, engine FROM system.tables "
            f"WHERE database = '{db}' AND name ILIKE '%{pattern}%' "
            f"ORDER BY name LIMIT {_SEARCH_SCAN_CAP}"
        )
        columns = await self._execute_stats_query(
            f"SELECT name, database, table FROM system.columns "
            f"WHERE database = '{db}' AND name ILIKE '%{pattern}%' "
            f"ORDER BY name LIMIT {_SEARCH_SCAN_CAP}"
        )

        hits: list[DbObject] = []
        for r in tables:
            engine = r.get("engine") or ""
            is_matview = engine.endswith("View")
            cat = "matviews" if is_matview else "tables"
            native = "MATERIALIZED VIEW" if is_matview else engine
            hits.append(
                DbObject(r["name"], cat, namespace=r["database"], native_type=native)
            )
        for r in columns:
            hits.append(
                DbObject(
                    r["name"], "columns", namespace=r["database"],
                    native_type="COLUMN", meta={"table": r["table"]},
                )
            )

        return rank_object_matches(query, hits)[:limit]
