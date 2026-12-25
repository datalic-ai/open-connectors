"""Trino SupportsRowWrite — parameterized SQL build + off-thread apply.

Fake sync trino dbapi conn (no live DB): preview asserts the composed SQL +
bound params per kind (3-part ``"catalog"."schema"."table"`` with ``?``
placeholders); apply asserts the statement runs and the affected count is read
from the Trino DML result row. update/delete with no pk are refused; an unknown
kind raises; ``schema=None`` falls back to the connector's ``self._schema``.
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
from datalic_trino.connector import TrinoConnector


class _Cursor:
    def __init__(self, recorder, count):
        self._recorder = recorder
        self._count = count
        self.closed = False

    def execute(self, sql, params=None):
        self._recorder.append((sql, params))

    def fetchall(self):
        # Trino DML returns a single row holding the affected-row count.
        return [(self._count,)]

    def close(self):
        self.closed = True


class _Conn:
    def __init__(self, count=1):
        self.executed = []
        self._count = count

    def cursor(self):
        return _Cursor(self.executed, self._count)


def _connector(count=1):
    c = TrinoConnector.__new__(TrinoConnector)
    c._catalog = "iceberg"
    c._schema = "default"
    c._conn = _Conn(count)
    return c


def test_connector_satisfies_protocol():
    assert isinstance(_connector(), SupportsRowWrite)


def test_update_preview_is_parameterized_with_set_then_pk_params():
    c = _connector()
    edit = RowEdit(table="orders", kind=ROW_WRITE_UPDATE, schema="sales",
                   pk={"id": 5}, values={"status": "shipped", "qty": 3})
    pv = asyncio.run(c.preview_row_edit(edit))
    assert pv.sql == (
        'UPDATE "iceberg"."sales"."orders" '
        'SET "status" = ?, "qty" = ? WHERE "id" = ?'
    )
    assert pv.params == ["shipped", 3, 5]  # SET values first, then PK
    assert pv.kind == ROW_WRITE_UPDATE


def test_insert_preview():
    c = _connector()
    edit = RowEdit(table="orders", kind=ROW_WRITE_INSERT, values={"id": 9, "status": "new"})
    pv = asyncio.run(c.preview_row_edit(edit))
    assert pv.sql == (
        'INSERT INTO "iceberg"."default"."orders" ("id", "status") VALUES (?, ?)'
    )
    assert pv.params == [9, "new"]


def test_delete_preview():
    c = _connector()
    edit = RowEdit(table="orders", kind=ROW_WRITE_DELETE, pk={"id": 5})
    pv = asyncio.run(c.preview_row_edit(edit))
    assert pv.sql == 'DELETE FROM "iceberg"."default"."orders" WHERE "id" = ?'
    assert pv.params == [5]


def test_schema_none_falls_back_to_connected_schema_in_preview_and_apply():
    c = _connector(count=1)
    edit = RowEdit(table="orders", kind=ROW_WRITE_INSERT, values={"id": 1})
    pv = asyncio.run(c.preview_row_edit(edit))
    assert pv.sql == 'INSERT INTO "iceberg"."default"."orders" ("id") VALUES (?)'
    n = asyncio.run(c.apply_row_edit(edit))
    assert n == 1
    assert c._conn.executed[0][0].startswith('INSERT INTO "iceberg"."default"."orders"')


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


def test_apply_returns_affected_count_from_dml_result_row():
    c = _connector(count=2)
    n = asyncio.run(c.apply_row_edit(RowEdit(table="orders", kind=ROW_WRITE_DELETE, pk={"id": 5})))
    assert n == 2
    sql, params = c._conn.executed[0]
    assert sql == 'DELETE FROM "iceberg"."default"."orders" WHERE "id" = ?'
    assert params == [5]
