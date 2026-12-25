"""SQL Server SupportsRowWrite — bracket quoting + ``?`` placeholders.

Fake aioodbc pool/cursor (no live DB): preview asserts the composed T-SQL +
bound params per kind; apply asserts the statement runs, the connection is
committed (aioodbc does not autocommit), and ``cursor.rowcount`` is returned.
"""

import asyncio
from contextlib import asynccontextmanager

import pytest

from datalic_db_core import (
    ROW_WRITE_DELETE,
    ROW_WRITE_INSERT,
    ROW_WRITE_UPDATE,
    RowEdit,
    SupportsRowWrite,
)
from datalic_sqlserver.connector import SQLServerConnector


class _Cursor:
    def __init__(self, rowcount=1):
        self.rowcount = rowcount
        self.executed = []

    async def __aenter__(self):
        return self

    async def __aexit__(self, *a):
        return False

    async def execute(self, sql, params=None):
        self.executed.append((sql, params))


class _Conn:
    def __init__(self, cur):
        self._cur = cur
        self.committed = 0

    def cursor(self):
        return self._cur

    async def commit(self):
        self.committed += 1


class _Pool:
    def __init__(self, conn):
        self._conn = conn

    @asynccontextmanager
    async def acquire(self):
        yield self._conn


def _connector(rowcount=1):
    c = SQLServerConnector.__new__(SQLServerConnector)
    # SQLServerConnector stores the configured schema here (default "dbo"); the
    # row-write mixin must read the same attribute, or an edit with no explicit
    # schema raises AttributeError and 500s on commit.
    c._schema = "dbo"
    c._database = "shop"
    c._pool = _Pool(_Conn(_Cursor(rowcount)))
    return c


def test_connector_satisfies_protocol():
    assert isinstance(_connector(), SupportsRowWrite)


def test_update_uses_brackets_and_qmark_placeholders_set_then_pk():
    c = _connector()
    pv = asyncio.run(c.preview_row_edit(
        RowEdit(table="orders", kind=ROW_WRITE_UPDATE, schema="sales",
                pk={"id": 5}, values={"status": "shipped", "qty": 3})
    ))
    assert pv.sql == "UPDATE [sales].[orders] SET [status] = ?, [qty] = ? WHERE [id] = ?"
    assert pv.params == ["shipped", 3, 5]  # SET values first, then PK
    assert pv.kind == ROW_WRITE_UPDATE


def test_insert_preview():
    c = _connector()
    pv = asyncio.run(c.preview_row_edit(
        RowEdit(table="orders", kind=ROW_WRITE_INSERT, values={"id": 9, "status": "new"})
    ))
    assert pv.sql == "INSERT INTO [dbo].[orders] ([id], [status]) VALUES (?, ?)"
    assert pv.params == [9, "new"]


def test_delete_preview():
    c = _connector()
    pv = asyncio.run(c.preview_row_edit(
        RowEdit(table="orders", kind=ROW_WRITE_DELETE, pk={"id": 5})
    ))
    assert pv.sql == "DELETE FROM [dbo].[orders] WHERE [id] = ?"
    assert pv.params == [5]


def test_update_without_pk_is_refused():
    c = _connector()
    with pytest.raises(ValueError, match="requires a primary key"):
        asyncio.run(c.preview_row_edit(
            RowEdit(table="orders", kind=ROW_WRITE_UPDATE, values={"status": "x"})
        ))


def test_delete_without_pk_is_refused():
    c = _connector()
    with pytest.raises(ValueError, match="requires a primary key"):
        asyncio.run(c.preview_row_edit(RowEdit(table="orders", kind=ROW_WRITE_DELETE)))


def test_unknown_kind_raises():
    c = _connector()
    with pytest.raises(ValueError, match="unknown row-write kind: bogus"):
        asyncio.run(c.preview_row_edit(RowEdit(table="orders", kind="bogus")))


def test_apply_commits_and_returns_rowcount():
    c = _connector(rowcount=2)
    n = asyncio.run(c.apply_row_edit(RowEdit(table="orders", kind=ROW_WRITE_DELETE, pk={"id": 5})))
    assert n == 2
    conn = c._pool._conn
    assert conn._cur.executed[0][0].startswith("DELETE FROM [dbo].[orders]")
    assert conn._cur.executed[0][1] == [5]
    # aioodbc does not autocommit — the write must be committed explicitly.
    assert conn.committed == 1


def test_edit_without_schema_falls_back_to_configured_schema():
    """An edit with schema=None must qualify with the connector's configured
    schema, not blow up reading a non-existent attribute. This is the path the
    editable grid hits when its objects carry no namespace, which used to raise
    AttributeError and 500 on commit.
    """
    c = _connector()
    pv = asyncio.run(c.preview_row_edit(
        RowEdit(table="orders", kind=ROW_WRITE_UPDATE, schema=None,
                pk={"id": 5}, values={"status": "shipped"})
    ))
    assert pv.sql == "UPDATE [dbo].[orders] SET [status] = ? WHERE [id] = ?"
    n = asyncio.run(c.apply_row_edit(
        RowEdit(table="orders", kind=ROW_WRITE_UPDATE, schema=None,
                pk={"id": 5}, values={"status": "shipped"})
    ))
    assert n == 1
