"""PostgreSQL SupportsObjectDDL — per-object DDL composition.

Fake asyncpg pool (the no-live-DB pattern shared with test_objects.py). Asserts
the catalog query + the CREATE header wrapped around what Postgres's own
definition functions return bare.
"""

import asyncio
from contextlib import asynccontextmanager

import pytest

from datalic_db_core import SupportsObjectDDL
from datalic_postgresql.connector import PostgreSQLConnector


class _Conn:
    def __init__(self, row=None, rows=None):
        self.row = row
        self.rows = rows or []
        self.calls = []

    async def fetchrow(self, sql, *params):
        self.calls.append((sql, params))
        return self.row

    async def fetch(self, sql, *params):
        self.calls.append((sql, params))
        return self.rows


class _Pool:
    def __init__(self, conn):
        self._conn = conn

    @asynccontextmanager
    async def acquire(self):
        yield self._conn


def _connector(row=None, rows=None):
    conn = PostgreSQLConnector.__new__(PostgreSQLConnector)
    conn._schema = "public"
    conn._pool = _Pool(_Conn(row=row, rows=rows))
    return conn


def test_connector_satisfies_protocol():
    assert isinstance(_connector(), SupportsObjectDDL)


def test_non_ddl_category_raises_without_touching_db():
    conn = _connector()
    with pytest.raises(ValueError, match="no DDL for object category: roles"):
        asyncio.run(conn.get_object_ddl("admin", "roles"))
    assert conn._pool._conn.calls == []  # rejected before any query


def test_view_wraps_viewdef_in_create():
    conn = _connector(row={"body": "SELECT id FROM orders WHERE active;"})
    ddl = asyncio.run(conn.get_object_ddl("v_active", "views", namespace="sales"))
    sql, params = conn._pool._conn.calls[0]
    assert "pg_get_viewdef" in sql and params == ("sales", "v_active", "v")
    assert ddl == 'CREATE OR REPLACE VIEW "sales"."v_active" AS\nSELECT id FROM orders WHERE active;'


def test_matview_uses_relkind_m_and_matview_header():
    conn = _connector(row={"body": "SELECT 1;"})
    ddl = asyncio.run(conn.get_object_ddl("mv_daily", "matviews"))
    _, params = conn._pool._conn.calls[0]
    assert params == ("public", "mv_daily", "m")
    assert ddl.startswith('CREATE MATERIALIZED VIEW "public"."mv_daily" AS')


def test_function_emits_all_overloads():
    conn = _connector(rows=[{"def": "CREATE FUNCTION calc(a int) ..."},
                            {"def": "CREATE FUNCTION calc(a text) ..."}])
    ddl = asyncio.run(conn.get_object_ddl("calc", "functions"))
    sql, params = conn._pool._conn.calls[0]
    assert "pg_get_functiondef" in sql and params == ("public", "calc", "f")
    assert ddl.count("CREATE FUNCTION calc") == 2


def test_procedure_passes_prokind_p():
    conn = _connector(rows=[{"def": "CREATE PROCEDURE do_it() ..."}])
    asyncio.run(conn.get_object_ddl("do_it", "procedures"))
    _, params = conn._pool._conn.calls[0]
    assert params == ("public", "do_it", "p")


def test_trigger_appends_semicolon():
    conn = _connector(row={"def": "CREATE TRIGGER t AFTER INSERT ON orders ..."})
    ddl = asyncio.run(conn.get_object_ddl("t", "triggers"))
    assert "pg_get_triggerdef" in conn._pool._conn.calls[0][0]
    assert ddl.endswith("...;")


def test_sequence_composes_create_sequence():
    conn = _connector(row={
        "data_type": "bigint", "start_value": "1", "minimum_value": "1",
        "maximum_value": "9223372036854775807", "increment": "1",
        "cycle_option": "NO",
    })
    ddl = asyncio.run(conn.get_object_ddl("orders_id_seq", "sequences"))
    assert ddl.startswith('CREATE SEQUENCE "public"."orders_id_seq"')
    assert "AS bigint" in ddl and "INCREMENT BY 1" in ddl
    assert "CYCLE" not in ddl  # cycle_option NO


def test_missing_object_raises():
    conn = _connector(row=None)
    with pytest.raises(ValueError, match="view not found: public.gone"):
        asyncio.run(conn.get_object_ddl("gone", "views"))


def test_table_delegates_to_get_ddl():
    conn = _connector()

    async def _fake_get_ddl(name, schema=None):
        return f"CREATE TABLE {name} (id int);"

    conn.get_ddl = _fake_get_ddl
    ddl = asyncio.run(conn.get_object_ddl("orders", "tables"))
    assert ddl == "CREATE TABLE orders (id int);"
    assert conn._pool._conn.calls == []  # delegated, no object-DDL query
