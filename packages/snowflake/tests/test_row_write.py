"""Snowflake SupportsRowWrite — double-quote quoting + %s placeholders.

Stubbed sync connection (no live Snowflake). preview asserts the dialect SQL +
bound params; apply asserts the statement runs through the cursor and returns
rowcount.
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
from datalic_snowflake.connector import SnowflakeConnector


class _Cursor:
    def __init__(self, rowcount=1):
        self.rowcount = rowcount
        self.executed = []

    def execute(self, sql, params=None):
        self.executed.append((sql, params))

    def close(self):
        pass


class _Conn:
    def __init__(self, cur):
        self._cur = cur

    def cursor(self):
        return self._cur


def _connector(rowcount=1):
    c = SnowflakeConnector.__new__(SnowflakeConnector)
    c._schema = "PUBLIC"
    c._conn = _Conn(_Cursor(rowcount))
    return c


def test_connector_satisfies_protocol():
    assert isinstance(_connector(), SupportsRowWrite)


def test_update_uses_double_quotes_and_pyformat():
    c = _connector()
    pv = asyncio.run(c.preview_row_edit(
        RowEdit(table="ORDERS", kind=ROW_WRITE_UPDATE, pk={"ID": 5}, values={"STATUS": "shipped"})
    ))
    assert pv.sql == 'UPDATE "PUBLIC"."ORDERS" SET "STATUS" = %s WHERE "ID" = %s'
    assert pv.params == ["shipped", 5]


def test_insert_and_delete_previews():
    c = _connector()
    ins = asyncio.run(c.preview_row_edit(RowEdit(table="ORDERS", kind=ROW_WRITE_INSERT, values={"ID": 9})))
    assert ins.sql == 'INSERT INTO "PUBLIC"."ORDERS" ("ID") VALUES (%s)'
    dele = asyncio.run(c.preview_row_edit(RowEdit(table="ORDERS", kind=ROW_WRITE_DELETE, pk={"ID": 5})))
    assert dele.sql == 'DELETE FROM "PUBLIC"."ORDERS" WHERE "ID" = %s'


def test_delete_without_pk_refused():
    c = _connector()
    with pytest.raises(ValueError, match="requires a primary key"):
        asyncio.run(c.preview_row_edit(RowEdit(table="ORDERS", kind=ROW_WRITE_DELETE)))


def test_apply_returns_rowcount():
    c = _connector(rowcount=2)
    n = asyncio.run(c.apply_row_edit(RowEdit(table="ORDERS", kind=ROW_WRITE_DELETE, pk={"ID": 5})))
    assert n == 2
    assert c._conn._cur.executed[0][0].startswith('DELETE FROM "PUBLIC"."ORDERS"')
