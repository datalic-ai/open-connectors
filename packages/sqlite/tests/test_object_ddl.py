"""SQLite SupportsObjectDDL — sqlite_master.sql lookup per object kind.

No live DB — a fake aiosqlite connection records the composed SQL + params and
returns a canned row, so we pin the sqlite_master query, the category→type map,
and the missing-object guard without a server.
"""

import asyncio
from contextlib import asynccontextmanager

import pytest

from datalic_db_core import SupportsObjectDDL
from datalic_sqlite.connector import SQLiteConnector


class _Cursor:
    def __init__(self, row):
        self._row = row

    async def fetchone(self):
        return self._row


class _Conn:
    def __init__(self, row=None):
        self.row = row
        self.calls = []

    @asynccontextmanager
    async def execute(self, sql, *params):
        self.calls.append((sql, params[0] if params else ()))
        yield _Cursor(self.row)


def _connector(row=None):
    c = SQLiteConnector.__new__(SQLiteConnector)
    c._read_only = False
    c._conn = _Conn(row=row)
    return c


def test_connector_satisfies_protocol():
    assert isinstance(_connector(), SupportsObjectDDL)


def test_non_ddl_category_raises_without_touching_db():
    c = _connector()
    with pytest.raises(ValueError, match="no DDL for object category: indexes"):
        asyncio.run(c.get_object_ddl("idx_orders", "indexes"))
    assert c._conn.calls == []  # rejected before any query


def test_unknown_category_raises_without_touching_db():
    c = _connector()
    with pytest.raises(ValueError, match="no DDL for object category: bogus"):
        asyncio.run(c.get_object_ddl("x", "bogus"))
    assert c._conn.calls == []


def test_table_returns_sqlite_master_sql():
    c = _connector(row={"sql": "CREATE TABLE orders (id INTEGER PRIMARY KEY);"})
    ddl = asyncio.run(c.get_object_ddl("orders", "tables"))
    sql, params = c._conn.calls[0]
    assert "sqlite_master" in sql and "WHERE name = ? AND type = ?" in sql
    assert params == ("orders", "table")
    assert ddl == "CREATE TABLE orders (id INTEGER PRIMARY KEY);"


def test_view_passes_view_type():
    c = _connector(row={"sql": "CREATE VIEW active AS SELECT * FROM orders;"})
    ddl = asyncio.run(c.get_object_ddl("active", "views"))
    _, params = c._conn.calls[0]
    assert params == ("active", "view")
    assert ddl.startswith("CREATE VIEW active")


def test_trigger_passes_trigger_type():
    c = _connector(row={"sql": "CREATE TRIGGER trg AFTER INSERT ON orders BEGIN END;"})
    ddl = asyncio.run(c.get_object_ddl("trg", "triggers"))
    _, params = c._conn.calls[0]
    assert params == ("trg", "trigger")
    assert "CREATE TRIGGER trg" in ddl


def test_missing_object_raises():
    c = _connector(row=None)
    with pytest.raises(ValueError, match="table not found: gone"):
        asyncio.run(c.get_object_ddl("gone", "tables"))


def test_null_sql_raises():
    # Auto-created objects (e.g. an implicit autoindex) have a NULL sql; that is
    # not renderable DDL, so it raises rather than returning an empty string.
    c = _connector(row={"sql": None})
    with pytest.raises(ValueError, match="view not found: auto"):
        asyncio.run(c.get_object_ddl("auto", "views"))
