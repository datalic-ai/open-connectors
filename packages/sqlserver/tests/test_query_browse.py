"""SQL Server grid contract: execute sort/page, read_rows sort, count_rows.

No live server — a fake async cursor records the composed SQL so we can pin the
square-bracket quoting + OFFSET/FETCH spelling without a database. SQL Server has
no LIMIT; OFFSET/FETCH requires an ORDER BY, so the offset-only path must emit the
``ORDER BY (SELECT NULL)`` stable no-op for the FETCH to be legal.
"""

import asyncio

import pytest

from datalic_db_core import SupportsRowCount, SupportsRowRead
from datalic_sqlserver import CAPABILITIES
from datalic_sqlserver.connector import SQLServerConnector


class _Cursor:
    def __init__(self, rows, columns):
        self._rows = rows
        self.description = [(c,) for c in columns] if columns else None
        self.calls = []

    async def execute(self, sql, *params):
        self.calls.append(sql)

    async def fetchall(self):
        return self._rows

    async def fetchone(self):
        return self._rows[0] if self._rows else None


class _CursorCtx:
    def __init__(self, cursor):
        self._cursor = cursor

    async def __aenter__(self):
        return self._cursor

    async def __aexit__(self, *exc):
        return False


class _Conn:
    def __init__(self, cursor):
        self._cursor = cursor

    def cursor(self):
        return _CursorCtx(self._cursor)


class _ConnCtx:
    def __init__(self, conn):
        self._conn = conn

    async def __aenter__(self):
        return self._conn

    async def __aexit__(self, *exc):
        return False


class _Pool:
    def __init__(self, cursor):
        self._conn = _Conn(cursor)

    def acquire(self):
        return _ConnCtx(self._conn)


def _connector(rows=None, columns=None):
    c = SQLServerConnector.__new__(SQLServerConnector)
    c._schema = "dbo"
    c._database = "testdb"
    c._cursor = _Cursor(rows or [], columns or [])
    c._pool = _Pool(c._cursor)
    return c


def test_connector_satisfies_protocols():
    c = _connector()
    assert isinstance(c, SupportsRowRead)
    assert isinstance(c, SupportsRowCount)


def test_capabilities_exported():
    assert CAPABILITIES.sample is True


def test_execute_wraps_subquery_for_sort_and_page():
    c = _connector(rows=[("a",)], columns=["x"])
    asyncio.run(c.execute(
        "SELECT * FROM t", max_rows=50,
        order_by="created_at", order_dir="desc", offset=100,
    ))
    sql = c._cursor.calls[0]
    assert sql == (
        "SELECT * FROM (SELECT * FROM t) ORDER BY [created_at] DESC "
        "OFFSET 100 ROWS FETCH NEXT 51 ROWS ONLY"
    )


def test_execute_offset_only_uses_select_null_ordering():
    c = _connector(rows=[], columns=["x"])
    asyncio.run(c.execute("SELECT * FROM t", max_rows=50, offset=100))
    sql = c._cursor.calls[0]
    assert sql == (
        "SELECT * FROM (SELECT * FROM t) ORDER BY (SELECT NULL) "
        "OFFSET 100 ROWS FETCH NEXT 51 ROWS ONLY"
    )


def test_execute_default_path_unchanged():
    c = _connector(rows=[], columns=["x"])
    asyncio.run(c.execute("SELECT * FROM t", max_rows=50))
    # No sort/offset: keeps the existing TOP-based wrap, no subquery added.
    assert c._cursor.calls[0] == "SELECT TOP 51 * FROM t"


def test_execute_rejects_unknown_direction():
    c = _connector()
    with pytest.raises(ValueError, match="unknown sort direction"):
        asyncio.run(c.execute("SELECT 1", order_by="x", order_dir="sideways"))


def test_read_rows_sorts_with_quoted_column():
    c = _connector(rows=[], columns=["x"])
    asyncio.run(c.read_rows("orders", limit=20, offset=40, order_by="total"))
    sql = c._cursor.calls[0]
    assert "[dbo].[orders]" in sql
    assert "ORDER BY [total] ASC" in sql
    assert "OFFSET 40 ROWS FETCH NEXT 20 ROWS ONLY" in sql


def test_read_rows_no_sort_uses_select_null_ordering():
    c = _connector(rows=[], columns=["x"])
    asyncio.run(c.read_rows("orders", limit=20, offset=40))
    assert "ORDER BY (SELECT NULL)" in c._cursor.calls[0]


def test_count_rows_uses_count_star():
    c = _connector(rows=[(7,)], columns=["count"])
    n = asyncio.run(c.count_rows("orders"))
    assert n == 7
    assert c._cursor.calls[0] == "SELECT COUNT(*) FROM [dbo].[orders]"
