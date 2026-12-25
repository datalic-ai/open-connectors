"""SQLite grid contract: execute sort/page, read_rows sort, count_rows.

No live DB — a fake aiosqlite connection records the composed SQL so we can pin
the ANSI double-quote quoting + LIMIT/OFFSET spelling without a server.
"""

import asyncio
from contextlib import asynccontextmanager

import pytest

from datalic_db_core import SupportsRowCount
from datalic_sqlite.connector import SQLiteConnector


class _Cursor:
    def __init__(self, rows, columns):
        self._rows = rows
        self.description = [(c,) for c in columns]

    async def fetchmany(self, n):
        return self._rows[:n]

    async def fetchall(self):
        return self._rows

    async def fetchone(self):
        return self._rows[0] if self._rows else None


class _Conn:
    def __init__(self, rows=None, columns=None):
        self.calls = []
        self._rows = rows or []
        self._columns = columns or []

    @asynccontextmanager
    async def execute(self, sql, *params):
        self.calls.append(sql)
        yield _Cursor(self._rows, self._columns)


def _connector(rows=None, columns=None):
    c = SQLiteConnector.__new__(SQLiteConnector)
    c._read_only = False
    c._conn = _Conn(rows, columns)
    return c


def test_connector_satisfies_rowcount_protocol():
    assert isinstance(_connector(), SupportsRowCount)


def test_execute_wraps_subquery_for_sort_and_page():
    c = _connector(rows=[("a",)], columns=["x"])
    asyncio.run(c.execute("SELECT * FROM t", max_rows=50, order_by="created_at", order_dir="desc", offset=100))
    sql = c._conn.calls[0]
    assert sql == 'SELECT * FROM (SELECT * FROM t) ORDER BY "created_at" DESC LIMIT 51 OFFSET 100'


def test_execute_default_path_runs_query_verbatim():
    c = _connector(rows=[], columns=["x"])
    asyncio.run(c.execute("SELECT * FROM t", max_rows=50))
    assert c._conn.calls[0] == "SELECT * FROM t"  # no wrap when no sort/offset


def test_execute_rejects_unknown_direction():
    c = _connector()
    with pytest.raises(ValueError, match="unknown sort direction"):
        asyncio.run(c.execute("SELECT 1", order_by="x", order_dir="sideways"))


def test_read_rows_sorts_with_quoted_column():
    c = _connector(rows=[], columns=["x"])
    asyncio.run(c.read_rows("orders", limit=20, offset=40, order_by="total", order_dir="asc"))
    # read_rows composes the table query, then execute wraps it for the page.
    sql = c._conn.calls[0]
    assert '"orders"' in sql and 'ORDER BY "total" ASC' in sql
    assert "LIMIT 20 OFFSET 40" in sql


def test_count_rows_uses_count_star():
    c = _connector(rows=[(7,)], columns=["count"])
    n = asyncio.run(c.count_rows("orders"))
    assert n == 7
    assert c._conn.calls[0] == 'SELECT COUNT(*) FROM "orders"'
