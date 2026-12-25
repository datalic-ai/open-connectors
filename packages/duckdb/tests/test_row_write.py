"""DuckDB SupportsRowWrite — parameterized SQL build + apply rowcount.

Fake synchronous DuckDB conn/cursor (no live DB): preview asserts the composed
SQL + bound params per kind in DuckDB's dialect (ANSI double-quote quoting, ``?``
positional placeholders, ``"schema"."table"`` qualification); apply asserts the
statement runs and the affected count comes from the DML result's first column
(DuckDB's ``cursor.rowcount`` is unreliable for DML).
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
from datalic_duckdb.connector import DuckDBConnector


class _Result:
    def __init__(self, count):
        self._count = count

    def fetchone(self):
        return (self._count,)


class _Cursor:
    def __init__(self, owner, count):
        self._owner = owner
        self._count = count
        self.closed = False

    def execute(self, sql, params=None):
        self._owner.executed.append((sql, params))
        return _Result(self._count)

    def close(self):
        self.closed = True


class _Conn:
    """Fake synchronous DuckDB handle capturing (sql, params) per cursor."""

    def __init__(self, count=1):
        self.executed = []
        self._count = count

    def cursor(self):
        return _Cursor(self, self._count)


def _connector(count=1):
    c = DuckDBConnector.__new__(DuckDBConnector)
    c._schema = "main"
    c._conn = _Conn(count)
    return c


def test_connector_satisfies_protocol():
    assert isinstance(_connector(), SupportsRowWrite)


def test_update_preview_is_parameterized_with_set_then_pk_params():
    c = _connector()
    edit = RowEdit(table="orders", kind=ROW_WRITE_UPDATE, schema="sales",
                   pk={"id": 5}, values={"status": "shipped", "qty": 3})
    pv = asyncio.run(c.preview_row_edit(edit))
    assert pv.sql == 'UPDATE "sales"."orders" SET "status" = ?, "qty" = ? WHERE "id" = ?'
    assert pv.params == ["shipped", 3, 5]  # SET values first, then PK
    assert pv.kind == ROW_WRITE_UPDATE


def test_insert_preview():
    c = _connector()
    edit = RowEdit(table="orders", kind=ROW_WRITE_INSERT, schema="sales",
                   values={"id": 9, "status": "new"})
    pv = asyncio.run(c.preview_row_edit(edit))
    assert pv.sql == 'INSERT INTO "sales"."orders" ("id", "status") VALUES (?, ?)'
    assert pv.params == [9, "new"]


def test_delete_preview():
    c = _connector()
    edit = RowEdit(table="orders", kind=ROW_WRITE_DELETE, schema="sales", pk={"id": 5})
    pv = asyncio.run(c.preview_row_edit(edit))
    assert pv.sql == 'DELETE FROM "sales"."orders" WHERE "id" = ?'
    assert pv.params == [5]


def test_schema_falls_back_to_connected_schema_in_preview():
    """An edit that omits schema qualifies against the connector's self._schema.

    DuckDBConnector stores the default namespace as self._schema (default
    'main'); reading any other attribute name here would raise AttributeError
    and surface as a 500 when the grid sends no namespace.
    """
    c = _connector()
    edit = RowEdit(table="orders", kind=ROW_WRITE_INSERT, values={"id": 1})
    pv = asyncio.run(c.preview_row_edit(edit))
    assert pv.sql == 'INSERT INTO "main"."orders" ("id") VALUES (?)'


def test_schema_falls_back_to_connected_schema_in_apply():
    c = _connector(count=1)
    n = asyncio.run(c.apply_row_edit(
        RowEdit(table="orders", kind=ROW_WRITE_INSERT, values={"id": 1})
    ))
    assert n == 1
    assert c._conn.executed[0][0] == 'INSERT INTO "main"."orders" ("id") VALUES (?)'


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


def test_apply_returns_affected_count_from_dml_result():
    c = _connector(count=2)
    n = asyncio.run(c.apply_row_edit(
        RowEdit(table="orders", kind=ROW_WRITE_DELETE, pk={"id": 5})
    ))
    assert n == 2
    assert c._conn.executed[0][0] == 'DELETE FROM "main"."orders" WHERE "id" = ?'
    assert c._conn.executed[0][1] == [5]
