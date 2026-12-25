"""PostgreSQL SupportsObjectList — category contract + per-category SQL.

Uses a fake asyncpg pool (the established no-live-DB pattern) so we can assert
the dialect SQL and row mapping without a server. The category set is the
contract the Console tree renders, so it's pinned explicitly.
"""

import asyncio
from contextlib import asynccontextmanager

import pytest

from datalic_db_core import SupportsObjectList
from datalic_postgresql.connector import PostgreSQLConnector


class _Conn:
    def __init__(self, rows):
        self.rows = rows
        self.calls = []

    async def fetch(self, sql, *params):
        self.calls.append((sql, params))
        return self.rows


class _Pool:
    def __init__(self, conn):
        self._conn = conn

    @asynccontextmanager
    async def acquire(self):
        yield self._conn


def _connector(rows=None):
    conn = PostgreSQLConnector.__new__(PostgreSQLConnector)
    conn._schema = "public"
    conn._pool = _Pool(_Conn(rows or []))
    return conn


def test_connector_satisfies_protocol():
    assert isinstance(_connector(), SupportsObjectList)


def test_category_set_is_postgres_taxonomy():
    cats = asyncio.run(_connector().list_object_categories())
    keys = [c.key for c in cats]
    assert keys == [
        "schemas", "tables", "views", "matviews", "functions", "procedures",
        "triggers", "sequences", "indexes", "types", "foreign_tables",
        "extensions", "roles",
    ]
    # Categories carry UI hints the tree renders verbatim.
    tables = next(c for c in cats if c.key == "tables")
    assert tables.label == "Tables" and tables.has_ddl and tables.has_children
    assert tables.native_term == "BASE TABLE"


def test_list_tables_uses_base_table_filter_and_schema():
    conn = _connector(rows=[{"table_name": "orders"}, {"table_name": "customers"}])
    objs = asyncio.run(conn.list_objects("tables", namespace="sales"))
    sql, params = conn._pool._conn.calls[0]
    assert "information_schema.tables" in sql
    assert params == ("sales", "BASE TABLE")
    assert [o.name for o in objs] == ["orders", "customers"]
    assert objs[0].category == "tables" and objs[0].namespace == "sales"


def test_list_views_filters_view_type():
    conn = _connector(rows=[{"table_name": "v_active"}])
    asyncio.run(conn.list_objects("views"))
    _, params = conn._pool._conn.calls[0]
    assert params == ("public", "VIEW")  # default schema applied


def test_list_functions_passes_prokind_f():
    conn = _connector(rows=[{"proname": "calc", "args": "a integer"}])
    objs = asyncio.run(conn.list_objects("functions"))
    sql, params = conn._pool._conn.calls[0]
    assert "pg_proc" in sql and params == ("public", "f")
    assert objs[0].meta["arguments"] == "a integer"


def test_list_roles_ignores_namespace_and_excludes_pg_internal():
    conn = _connector(rows=[{"rolname": "app_user", "rolsuper": False}])
    asyncio.run(conn.list_objects("roles", namespace="ignored"))
    sql, params = conn._pool._conn.calls[0]
    assert "pg_roles" in sql and "pg_%" in sql
    assert params == ()  # cluster-wide; schema not bound


def test_unknown_category_raises():
    with pytest.raises(ValueError, match="unknown object category: bogus"):
        asyncio.run(_connector().list_objects("bogus"))
