"""MySQL SupportsRowWrite — backtick quoting + %s placeholders.

Fake aiomysql pool/cursor (no live DB): preview asserts the dialect SQL + bound
params; apply asserts the statement runs and rowcount is returned.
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
from datalic_mysql.connector import MySQLConnector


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

    def cursor(self):
        return self._cur


class _Pool:
    def __init__(self, conn):
        self._conn = conn

    @asynccontextmanager
    async def acquire(self):
        yield self._conn


def _connector(rowcount=1):
    c = MySQLConnector.__new__(MySQLConnector)
    # MySQLConnector stores the connected database here (not `_schema`); the
    # row-write mixin must read the same attribute, or an edit with no explicit
    # schema raises AttributeError and 500s on commit.
    c._database = "shop"
    c._pool = _Pool(_Conn(_Cursor(rowcount)))
    return c


def test_connector_satisfies_protocol():
    assert isinstance(_connector(), SupportsRowWrite)


def test_update_uses_backticks_and_pyformat_placeholders():
    c = _connector()
    pv = asyncio.run(c.preview_row_edit(
        RowEdit(table="orders", kind=ROW_WRITE_UPDATE, pk={"id": 5}, values={"status": "shipped"})
    ))
    assert pv.sql == "UPDATE `shop`.`orders` SET `status` = %s WHERE `id` = %s"
    assert pv.params == ["shipped", 5]


def test_insert_and_delete_previews():
    c = _connector()
    ins = asyncio.run(c.preview_row_edit(RowEdit(table="orders", kind=ROW_WRITE_INSERT, values={"id": 9})))
    assert ins.sql == "INSERT INTO `shop`.`orders` (`id`) VALUES (%s)"
    dele = asyncio.run(c.preview_row_edit(RowEdit(table="orders", kind=ROW_WRITE_DELETE, pk={"id": 5})))
    assert dele.sql == "DELETE FROM `shop`.`orders` WHERE `id` = %s"


def test_update_without_pk_refused():
    c = _connector()
    with pytest.raises(ValueError, match="requires a primary key"):
        asyncio.run(c.preview_row_edit(RowEdit(table="orders", kind=ROW_WRITE_UPDATE, values={"a": 1})))


def test_apply_returns_rowcount():
    c = _connector(rowcount=3)
    n = asyncio.run(c.apply_row_edit(RowEdit(table="orders", kind=ROW_WRITE_DELETE, pk={"id": 5})))
    assert n == 3
    assert c._pool._conn._cur.executed[0][0].startswith("DELETE FROM `shop`.`orders`")


def test_edit_without_schema_falls_back_to_connected_database():
    """An edit with schema=None must qualify with the connector's database, not
    blow up reading a non-existent self._schema. This is the path the editable
    grid hits for a MySQL table (its objects carry no namespace), which used to
    raise AttributeError and 500 on commit.
    """
    c = _connector()
    pv = asyncio.run(c.preview_row_edit(
        RowEdit(table="orders", kind=ROW_WRITE_UPDATE, schema=None,
                pk={"id": 5}, values={"status": "shipped"})
    ))
    assert pv.sql == "UPDATE `shop`.`orders` SET `status` = %s WHERE `id` = %s"
    n = asyncio.run(c.apply_row_edit(
        RowEdit(table="orders", kind=ROW_WRITE_UPDATE, schema=None,
                pk={"id": 5}, values={"status": "shipped"})
    ))
    assert n == 1
