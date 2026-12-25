"""SQLite object catalog: SupportsObjectList over sqlite_master.

No live DB — a fake aiosqlite connection records the composed SQL and returns
canned dict-like rows so we can pin the sqlite_master queries, the category
taxonomy, and the unknown-category guard without a server.
"""

import asyncio
from contextlib import asynccontextmanager

import pytest

from datalic_db_core import DbObject, SupportsObjectList
from datalic_sqlite.connector import SQLiteConnector


class _Cursor:
    def __init__(self, rows):
        self._rows = rows

    async def fetchall(self):
        return self._rows


class _Conn:
    """Fake aiosqlite connection: records SQL, returns canned rows.

    ``rows`` maps a substring of the SQL to the row list that query yields, so
    one connection can serve several category queries in a single test.
    """

    def __init__(self, rows_by_match=None):
        self.calls = []
        self._rows_by_match = rows_by_match or {}

    @asynccontextmanager
    async def execute(self, sql, *params):
        self.calls.append(sql)
        rows = []
        for match, r in self._rows_by_match.items():
            if match in sql:
                rows = r
                break
        yield _Cursor(rows)


def _connector(rows_by_match=None):
    c = SQLiteConnector.__new__(SQLiteConnector)
    c._read_only = False
    c._conn = _Conn(rows_by_match)
    return c


def test_connector_satisfies_object_list_protocol():
    assert isinstance(_connector(), SupportsObjectList)


def test_categories_are_tables_views_indexes_triggers():
    c = _connector()
    cats = asyncio.run(c.list_object_categories())
    assert [cat.key for cat in cats] == ["tables", "views", "indexes", "triggers"]


def test_unknown_category_raises():
    c = _connector()
    with pytest.raises(ValueError, match="unknown object category"):
        asyncio.run(c.list_objects("bogus"))


def test_list_tables_queries_sqlite_master():
    c = _connector({"type='table'": [{"name": "orders"}, {"name": "users"}]})
    objs = asyncio.run(c.list_objects("tables"))
    sql = c._conn.calls[0]
    assert "sqlite_master" in sql
    assert "type='table'" in sql
    assert "NOT LIKE 'sqlite_%'" in sql
    assert all(isinstance(o, DbObject) and o.category == "tables" for o in objs)
    assert [o.name for o in objs] == ["orders", "users"]


def test_list_views_queries_sqlite_master():
    c = _connector({"type='view'": [{"name": "active_users"}]})
    objs = asyncio.run(c.list_objects("views"))
    assert "type='view'" in c._conn.calls[0]
    assert [o.name for o in objs] == ["active_users"]
    assert objs[0].category == "views"


def test_list_indexes_carries_table_meta():
    c = _connector(
        {"type='index'": [{"name": "idx_orders_id", "tbl_name": "orders"}]}
    )
    objs = asyncio.run(c.list_objects("indexes"))
    assert "type='index'" in c._conn.calls[0]
    assert objs[0].category == "indexes"
    assert objs[0].meta["table"] == "orders"


def test_list_triggers_selects_trigger_type_and_carries_table_meta():
    c = _connector(
        {"type='trigger'": [{"name": "trg_audit", "tbl_name": "orders"}]}
    )
    objs = asyncio.run(c.list_objects("triggers"))
    sql = c._conn.calls[0]
    assert "sqlite_master" in sql
    assert "type='trigger'" in sql
    assert objs[0].category == "triggers"
    assert objs[0].meta["table"] == "orders"
