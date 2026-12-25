"""Redshift SupportsRowWrite — parameterized SQL build + transactional apply.

Fake asyncpg pool (no live DB): preview asserts the composed SQL + bound params
per kind; apply asserts the statement runs inside a transaction and the affected
count is parsed from the command tag.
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
from datalic_redshift.connector import RedshiftConnector


class _Conn:
    def __init__(self, tag="UPDATE 1"):
        self.tag = tag
        self.executed = []
        self.in_txn = False

    @asynccontextmanager
    async def transaction(self):
        self.in_txn = True
        yield
        # left True so the test can assert the write happened inside a txn

    async def execute(self, sql, *params):
        assert self.in_txn, "row write must run inside a transaction"
        self.executed.append((sql, params))
        return self.tag


class _Pool:
    def __init__(self, conn):
        self._conn = conn

    @asynccontextmanager
    async def acquire(self):
        yield self._conn


def _connector(tag="UPDATE 1"):
    c = RedshiftConnector.__new__(RedshiftConnector)
    c._schema = "public"
    c._pool = _Pool(_Conn(tag))
    return c


def test_connector_satisfies_protocol():
    assert isinstance(_connector(), SupportsRowWrite)


def test_update_preview_is_parameterized_with_set_then_pk_params():
    c = _connector()
    edit = RowEdit(table="orders", kind=ROW_WRITE_UPDATE, schema="sales",
                   pk={"id": 5}, values={"status": "shipped", "qty": 3})
    pv = asyncio.run(c.preview_row_edit(edit))
    assert pv.sql == ('UPDATE "sales"."orders" SET "status" = $1, "qty" = $2 WHERE "id" = $3')
    assert pv.params == ["shipped", 3, 5]  # SET values first, then PK
    assert pv.kind == ROW_WRITE_UPDATE


def test_insert_preview():
    c = _connector()
    edit = RowEdit(table="orders", kind=ROW_WRITE_INSERT, values={"id": 9, "status": "new"})
    pv = asyncio.run(c.preview_row_edit(edit))
    assert pv.sql == 'INSERT INTO "public"."orders" ("id", "status") VALUES ($1, $2)'
    assert pv.params == [9, "new"]


def test_delete_preview():
    c = _connector()
    edit = RowEdit(table="orders", kind=ROW_WRITE_DELETE, pk={"id": 5})
    pv = asyncio.run(c.preview_row_edit(edit))
    assert pv.sql == 'DELETE FROM "public"."orders" WHERE "id" = $1'
    assert pv.params == [5]


def test_schema_none_falls_back_to_connected_schema_in_preview_and_apply():
    c = _connector(tag="UPDATE 1")
    edit = RowEdit(table="orders", kind=ROW_WRITE_UPDATE, schema=None,
                   pk={"id": 5}, values={"status": "x"})
    pv = asyncio.run(c.preview_row_edit(edit))
    assert pv.sql == 'UPDATE "public"."orders" SET "status" = $1 WHERE "id" = $2'
    n = asyncio.run(c.apply_row_edit(edit))
    assert n == 1
    assert c._pool._conn.executed[0][0].startswith('UPDATE "public"."orders"')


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


def test_apply_runs_in_transaction_and_parses_rows_affected():
    c = _connector(tag="DELETE 2")
    n = asyncio.run(c.apply_row_edit(RowEdit(table="orders", kind=ROW_WRITE_DELETE, pk={"id": 5})))
    assert n == 2
    assert c._pool._conn.executed[0][0].startswith('DELETE FROM "public"."orders"')
    assert c._pool._conn.in_txn  # the write ran inside a transaction


def test_insert_command_tag_count_parsed():
    c = _connector(tag="INSERT 0 1")
    n = asyncio.run(c.apply_row_edit(RowEdit(table="orders", kind=ROW_WRITE_INSERT, values={"id": 1})))
    assert n == 1
