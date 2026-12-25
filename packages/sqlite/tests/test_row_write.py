"""SQLite SupportsRowWrite — parameterized SQL build + apply (fake conn, no live DB).

Preview asserts the composed SQL + bound params per kind; apply asserts the
statement executes, commits, and returns the cursor's rowcount. SQLite has no
schema namespace, so the statement targets just the quoted table name (the grid
sends ``schema=None``) and uses ``?`` positional placeholders.
"""

import asyncio

import pytest

from datalic_db_core import (
    ROW_WRITE_DELETE,
    ROW_WRITE_INSERT,
    ROW_WRITE_UPDATE,
    RowEdit,
    SupportsRowWrite,
)
from datalic_sqlite.connector import SQLiteConnector


class _Cursor:
    def __init__(self, rowcount):
        self.rowcount = rowcount


class _Conn:
    def __init__(self, rowcount=1):
        self.rowcount = rowcount
        self.executed = []
        self.commits = 0

    async def execute(self, sql, params=None):
        self.executed.append((sql, params))
        return _Cursor(self.rowcount)

    async def commit(self):
        self.commits += 1


def _connector(rowcount=1):
    c = SQLiteConnector.__new__(SQLiteConnector)
    c._conn = _Conn(rowcount)
    return c


def test_connector_satisfies_protocol():
    assert isinstance(_connector(), SupportsRowWrite)


def test_update_preview_is_parameterized_with_set_then_pk_params():
    c = _connector()
    edit = RowEdit(table="orders", kind=ROW_WRITE_UPDATE,
                   pk={"id": 5}, values={"status": "shipped", "qty": 3})
    pv = asyncio.run(c.preview_row_edit(edit))
    assert pv.sql == 'UPDATE "orders" SET "status" = ?, "qty" = ? WHERE "id" = ?'
    assert pv.params == ["shipped", 3, 5]  # SET values first, then PK
    assert pv.kind == ROW_WRITE_UPDATE


def test_insert_preview():
    c = _connector()
    edit = RowEdit(table="orders", kind=ROW_WRITE_INSERT, values={"id": 9, "status": "new"})
    pv = asyncio.run(c.preview_row_edit(edit))
    assert pv.sql == 'INSERT INTO "orders" ("id", "status") VALUES (?, ?)'
    assert pv.params == [9, "new"]


def test_delete_preview():
    c = _connector()
    edit = RowEdit(table="orders", kind=ROW_WRITE_DELETE, pk={"id": 5})
    pv = asyncio.run(c.preview_row_edit(edit))
    assert pv.sql == 'DELETE FROM "orders" WHERE "id" = ?'
    assert pv.params == [5]


def test_update_without_pk_is_refused():
    c = _connector()
    edit = RowEdit(table="orders", kind=ROW_WRITE_UPDATE, values={"status": "x"})
    with pytest.raises(ValueError, match="requires a primary key"):
        asyncio.run(c.preview_row_edit(edit))


def test_delete_without_pk_is_refused():
    c = _connector()
    with pytest.raises(ValueError, match="requires a primary key"):
        asyncio.run(c.preview_row_edit(RowEdit(table="orders", kind=ROW_WRITE_DELETE)))


def test_unknown_kind_raises():
    c = _connector()
    with pytest.raises(ValueError, match="unknown row-write kind: bogus"):
        asyncio.run(c.preview_row_edit(RowEdit(table="orders", kind="bogus")))


def test_apply_executes_commits_and_returns_rowcount():
    c = _connector(rowcount=2)
    n = asyncio.run(c.apply_row_edit(RowEdit(table="orders", kind=ROW_WRITE_DELETE, pk={"id": 5})))
    assert n == 2
    assert c._conn.executed[0][0].startswith('DELETE FROM "orders"')
    assert c._conn.executed[0][1] == [5]
    assert c._conn.commits == 1


def test_schema_none_is_ignored_through_preview_and_apply():
    """SQLite has no schema namespace — the grid sends schema=None and the
    statement targets just the quoted table. Both preview and apply must work
    on that path without reading any schema attribute off the connector."""
    c = _connector(rowcount=1)
    edit = RowEdit(table="orders", kind=ROW_WRITE_UPDATE, schema=None,
                   pk={"id": 1}, values={"status": "done"})
    pv = asyncio.run(c.preview_row_edit(edit))
    assert pv.sql == 'UPDATE "orders" SET "status" = ? WHERE "id" = ?'
    assert pv.params == ["done", 1]
    n = asyncio.run(c.apply_row_edit(edit))
    assert n == 1
    assert c._conn.executed[0][0].startswith('UPDATE "orders"')
