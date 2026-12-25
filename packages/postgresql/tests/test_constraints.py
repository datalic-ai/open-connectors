"""PostgreSQL SupportsConstraints — catalog query + row mapping.

Uses a fake asyncpg pool (the no-live-DB pattern shared with test_objects.py)
so we can assert the dialect SQL and the pg_constraint row → ConstraintInfo
mapping without a server.
"""

import asyncio
from contextlib import asynccontextmanager

from datalic_db_core import (
    CONSTRAINT_CHECK,
    CONSTRAINT_FOREIGN_KEY,
    CONSTRAINT_PRIMARY_KEY,
    CONSTRAINT_UNIQUE,
    SupportsConstraints,
)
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
    assert isinstance(_connector(), SupportsConstraints)


def test_query_binds_schema_and_table_and_filters_constraint_types():
    conn = _connector()
    asyncio.run(conn.get_constraints("orders", schema="sales"))
    sql, params = conn._pool._conn.calls[0]
    assert "pg_constraint" in sql
    assert "con.contype IN ('p', 'f', 'u', 'c')" in sql
    assert params == ("sales", "orders")


def test_default_schema_applied_when_namespace_omitted():
    conn = _connector()
    asyncio.run(conn.get_constraints("orders"))
    _, params = conn._pool._conn.calls[0]
    assert params == ("public", "orders")


def test_primary_key_maps_columns_only():
    conn = _connector(rows=[{
        "name": "orders_pkey", "contype": "p", "definition": "PRIMARY KEY (id)",
        "upd": " ", "del": " ", "ref_table": None,
        "columns": ["id"], "ref_columns": None,
    }])
    cons = asyncio.run(conn.get_constraints("orders"))
    assert cons[0].kind == CONSTRAINT_PRIMARY_KEY
    assert cons[0].columns == ["id"]
    assert cons[0].referenced_table is None
    assert cons[0].check_clause is None


def test_foreign_key_resolves_target_and_decodes_actions():
    conn = _connector(rows=[{
        "name": "orders_customer_fk", "contype": "f",
        "definition": "FOREIGN KEY (customer_id) REFERENCES customers(id)",
        "upd": "a", "del": "c", "ref_table": "customers",
        "columns": ["customer_id"], "ref_columns": ["id"],
    }])
    fk = asyncio.run(conn.get_constraints("orders"))[0]
    assert fk.kind == CONSTRAINT_FOREIGN_KEY
    assert fk.columns == ["customer_id"]
    assert fk.referenced_table == "customers"
    assert fk.referenced_columns == ["id"]
    assert fk.on_update == "NO ACTION"  # 'a'
    assert fk.on_delete == "CASCADE"    # 'c'


def test_check_keeps_full_clause():
    conn = _connector(rows=[{
        "name": "orders_amount_check", "contype": "c",
        "definition": "CHECK ((amount > 0))",
        "upd": " ", "del": " ", "ref_table": None,
        "columns": None, "ref_columns": None,
    }])
    chk = asyncio.run(conn.get_constraints("orders"))[0]
    assert chk.kind == CONSTRAINT_CHECK
    assert chk.check_clause == "CHECK ((amount > 0))"
    assert chk.columns == []


def test_unique_maps_columns():
    conn = _connector(rows=[{
        "name": "orders_email_key", "contype": "u", "definition": "UNIQUE (email)",
        "upd": " ", "del": " ", "ref_table": None,
        "columns": ["email"], "ref_columns": None,
    }])
    uq = asyncio.run(conn.get_constraints("orders"))[0]
    assert uq.kind == CONSTRAINT_UNIQUE
    assert uq.columns == ["email"]
