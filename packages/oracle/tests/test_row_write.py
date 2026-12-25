"""Oracle SupportsRowWrite — parameterized SQL build + committed apply.

Fake oracledb pool (no live DB): preview asserts the composed SQL + bound params
per kind (numbered ``:n`` binds, ANSI ``"SCHEMA"."TABLE"`` quoting); apply
asserts the statement runs, the transaction is committed (Oracle does not
autocommit), and ``cursor.rowcount`` is returned.
"""

import asyncio
from contextlib import asynccontextmanager, contextmanager

import pytest

from datalic_db_core import (
    ROW_WRITE_DELETE,
    ROW_WRITE_INSERT,
    ROW_WRITE_UPDATE,
    RowEdit,
    SupportsRowWrite,
)
from datalic_oracle.connector import OracleConnector


class _Cursor:
    def __init__(self, conn, rowcount):
        self._conn = conn
        self.rowcount = rowcount

    async def execute(self, sql, params=None):
        self._conn.executed.append((sql, params))


class _Conn:
    def __init__(self, rowcount):
        self._rowcount = rowcount
        self.executed = []
        self.committed = False

    @contextmanager
    def cursor(self):
        yield _Cursor(self, self._rowcount)

    async def commit(self):
        self.committed = True


class _Pool:
    def __init__(self, conn):
        self._conn = conn

    @asynccontextmanager
    async def acquire(self):
        yield self._conn


def _connector(rowcount=1):
    c = OracleConnector.__new__(OracleConnector)
    c._schema = "HR"
    c._pool = _Pool(_Conn(rowcount))
    return c


def test_connector_satisfies_protocol():
    assert isinstance(_connector(), SupportsRowWrite)


def test_update_preview_is_parameterized_with_set_then_pk_params():
    c = _connector()
    edit = RowEdit(table="ORDERS", kind=ROW_WRITE_UPDATE, schema="SALES",
                   pk={"ID": 5}, values={"STATUS": "shipped", "QTY": 3})
    pv = asyncio.run(c.preview_row_edit(edit))
    assert pv.sql == ('UPDATE "SALES"."ORDERS" SET "STATUS" = :1, "QTY" = :2 WHERE "ID" = :3')
    assert pv.params == ["shipped", 3, 5]  # SET values first, then PK
    assert pv.kind == ROW_WRITE_UPDATE


def test_insert_preview_uses_connected_schema_fallback():
    c = _connector()
    edit = RowEdit(table="ORDERS", kind=ROW_WRITE_INSERT, values={"ID": 9, "STATUS": "new"})
    pv = asyncio.run(c.preview_row_edit(edit))
    assert pv.sql == 'INSERT INTO "HR"."ORDERS" ("ID", "STATUS") VALUES (:1, :2)'
    assert pv.params == [9, "new"]


def test_delete_preview():
    c = _connector()
    edit = RowEdit(table="ORDERS", kind=ROW_WRITE_DELETE, schema="SALES", pk={"ID": 5})
    pv = asyncio.run(c.preview_row_edit(edit))
    assert pv.sql == 'DELETE FROM "SALES"."ORDERS" WHERE "ID" = :1'
    assert pv.params == [5]


def test_update_without_pk_is_refused():
    c = _connector()
    edit = RowEdit(table="ORDERS", kind=ROW_WRITE_UPDATE, values={"STATUS": "x"})
    with pytest.raises(ValueError, match="requires a primary key"):
        asyncio.run(c.preview_row_edit(edit))


def test_delete_without_pk_is_refused():
    c = _connector()
    with pytest.raises(ValueError, match="requires a primary key"):
        asyncio.run(c.preview_row_edit(RowEdit(table="ORDERS", kind=ROW_WRITE_DELETE)))


def test_unknown_kind_raises():
    c = _connector()
    with pytest.raises(ValueError, match="unknown row-write kind: bogus"):
        asyncio.run(c.preview_row_edit(RowEdit(table="ORDERS", kind="bogus")))


def test_apply_runs_and_commits_returning_rowcount():
    c = _connector(rowcount=2)
    n = asyncio.run(c.apply_row_edit(
        RowEdit(table="ORDERS", kind=ROW_WRITE_DELETE, schema="SALES", pk={"ID": 5})
    ))
    assert n == 2
    conn = c._pool._conn
    assert conn.executed[0][0] == 'DELETE FROM "SALES"."ORDERS" WHERE "ID" = :1'
    assert conn.executed[0][1] == [5]
    assert conn.committed, "Oracle does not autocommit — apply must commit the DML"


def test_apply_with_schema_none_uses_connected_schema_and_commits():
    c = _connector(rowcount=1)
    n = asyncio.run(c.apply_row_edit(
        RowEdit(table="ORDERS", kind=ROW_WRITE_INSERT, values={"ID": 1})
    ))
    assert n == 1
    conn = c._pool._conn
    assert conn.executed[0][0] == 'INSERT INTO "HR"."ORDERS" ("ID") VALUES (:1)'
    assert conn.committed
