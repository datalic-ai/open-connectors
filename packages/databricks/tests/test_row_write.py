r"""Databricks SupportsRowWrite — parameterized SQL build + apply.

Fake sync databricks-sql cursor (no live DB): preview asserts the composed
three-part backtick-quoted SQL + bound ``?`` params per kind; apply asserts the
statement runs and an affected-row count comes back. Pins the namespace shape:
the grid sends only schema + table, the catalog comes from the connection, and
the qualified name is ``\`catalog\`.\`schema\`.\`table\``` — a regression here
would either drop the catalog (writing the wrong table) or read a non-existent
``self._database`` attr and 500 on commit.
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
from datalic_databricks.connector import DatabricksConnector


class _Cursor:
    def __init__(self, rowcount=-1):
        self.rowcount = rowcount
        self.executed = []
        self.closed = False

    def execute(self, sql, params=None):
        self.executed.append((sql, params))

    def close(self):
        self.closed = True


class _Conn:
    def __init__(self, cursor):
        self._cursor = cursor

    def cursor(self):
        return self._cursor


def _connector(rowcount=-1, catalog="main", schema="default"):
    c = DatabricksConnector.__new__(DatabricksConnector)
    c._catalog = catalog
    c._schema = schema
    c._conn = _Conn(_Cursor(rowcount))

    async def _run(fn, *args):
        return fn(*args)

    c._run = _run
    return c


def test_connector_satisfies_protocol():
    assert isinstance(_connector(), SupportsRowWrite)


def test_update_preview_is_parameterized_three_part_set_then_pk():
    c = _connector()
    edit = RowEdit(table="orders", kind=ROW_WRITE_UPDATE, schema="sales",
                   pk={"id": 5}, values={"status": "shipped", "qty": 3})
    pv = asyncio.run(c.preview_row_edit(edit))
    assert pv.sql == (
        "UPDATE `main`.`sales`.`orders` SET `status` = ?, `qty` = ? WHERE `id` = ?"
    )
    assert pv.params == ["shipped", 3, 5]  # SET values first, then PK
    assert pv.kind == ROW_WRITE_UPDATE


def test_insert_preview():
    c = _connector()
    edit = RowEdit(table="orders", kind=ROW_WRITE_INSERT, schema="sales",
                   values={"id": 9, "status": "new"})
    pv = asyncio.run(c.preview_row_edit(edit))
    assert pv.sql == (
        "INSERT INTO `main`.`sales`.`orders` (`id`, `status`) VALUES (?, ?)"
    )
    assert pv.params == [9, "new"]


def test_delete_preview():
    c = _connector()
    edit = RowEdit(table="orders", kind=ROW_WRITE_DELETE, schema="sales", pk={"id": 5})
    pv = asyncio.run(c.preview_row_edit(edit))
    assert pv.sql == "DELETE FROM `main`.`sales`.`orders` WHERE `id` = ?"
    assert pv.params == [5]


def test_schema_falls_back_to_connection_schema_in_preview():
    c = _connector(schema="default")
    edit = RowEdit(table="orders", kind=ROW_WRITE_DELETE, pk={"id": 1})
    pv = asyncio.run(c.preview_row_edit(edit))
    assert pv.sql == "DELETE FROM `main`.`default`.`orders` WHERE `id` = ?"


def test_update_without_pk_is_refused():
    c = _connector()
    edit = RowEdit(table="orders", kind=ROW_WRITE_UPDATE, values={"status": "x"})
    with pytest.raises(ValueError, match="requires a primary key"):
        asyncio.run(c.preview_row_edit(edit))


def test_delete_without_pk_is_refused():
    c = _connector()
    with pytest.raises(ValueError, match="requires a primary key"):
        asyncio.run(c.preview_row_edit(RowEdit(table="orders", kind=ROW_WRITE_DELETE)))


def test_insert_without_values_is_refused():
    c = _connector()
    with pytest.raises(ValueError, match="insert requires"):
        asyncio.run(c.preview_row_edit(RowEdit(table="orders", kind=ROW_WRITE_INSERT)))


def test_unknown_kind_raises():
    c = _connector()
    with pytest.raises(ValueError, match="unknown row-write kind: bogus"):
        asyncio.run(c.preview_row_edit(RowEdit(table="orders", kind="bogus")))


def test_apply_runs_statement_and_returns_count():
    c = _connector(rowcount=1)
    n = asyncio.run(c.apply_row_edit(
        RowEdit(table="orders", kind=ROW_WRITE_DELETE, schema="sales", pk={"id": 5})
    ))
    assert n == 1
    cur = c._conn._cursor
    sql, params = cur.executed[0]
    assert sql == "DELETE FROM `main`.`sales`.`orders` WHERE `id` = ?"
    assert params == [5]
    assert cur.closed


def test_apply_reports_one_row_when_driver_rowcount_unreliable():
    # databricks-sql-connector reports -1 for DML; a single-row by-PK edit
    # should report 1 rather than surfacing the bogus -1 to the grid.
    c = _connector(rowcount=-1)
    n = asyncio.run(c.apply_row_edit(
        RowEdit(table="orders", kind=ROW_WRITE_UPDATE, schema="sales",
                pk={"id": 5}, values={"status": "shipped"})
    ))
    assert n == 1


def test_apply_falls_back_to_connection_schema():
    c = _connector(rowcount=1, schema="default")
    n = asyncio.run(c.apply_row_edit(
        RowEdit(table="orders", kind=ROW_WRITE_DELETE, pk={"id": 7})
    ))
    assert n == 1
    sql, params = c._conn._cursor.executed[0]
    assert sql == "DELETE FROM `main`.`default`.`orders` WHERE `id` = ?"
    assert params == [7]
