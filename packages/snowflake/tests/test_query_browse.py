"""Snowflake grid contract: execute sort/page, read_rows sort, count_rows.

No live warehouse — a fake cursor records the composed SQL so we can pin the
ANSI double-quote quoting + LIMIT/OFFSET spelling without a server.
"""

import asyncio

import pytest

from datalic_db_core import SupportsRowCount, SupportsRowRead
from datalic_snowflake import CAPABILITIES
from datalic_snowflake.connector import SnowflakeConnector


class _Cursor:
    def __init__(self, rows, columns):
        self._rows = rows
        self.description = [(c,) for c in columns] if columns else None
        self.calls = []

    def execute(self, sql, *params):
        self.calls.append(sql)

    def fetchall(self):
        return self._rows

    def fetchone(self):
        return self._rows[0] if self._rows else None

    def close(self):
        pass


class _Conn:
    def __init__(self, rows=None, columns=None):
        self._cursor = _Cursor(rows or [], columns or [])

    def cursor(self):
        return self._cursor


def _connector(rows=None, columns=None):
    c = SnowflakeConnector.__new__(SnowflakeConnector)
    c._read_only = False
    c._schema = "PUBLIC"
    c._conn = _Conn(rows, columns)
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
    sql = c._conn._cursor.calls[0]
    assert sql == 'SELECT * FROM (SELECT * FROM t) AS _q ORDER BY "created_at" DESC LIMIT 51 OFFSET 100'


def test_execute_default_path_unchanged():
    c = _connector(rows=[], columns=["x"])
    asyncio.run(c.execute("SELECT * FROM t", max_rows=50))
    # Default path keeps Snowflake's existing bare-LIMIT wrap (no sort/offset).
    assert c._conn._cursor.calls[0] == "SELECT * FROM t\nLIMIT 51"


def test_execute_rejects_unknown_direction():
    c = _connector()
    with pytest.raises(ValueError, match="unknown sort direction"):
        asyncio.run(c.execute("SELECT 1", order_by="x", order_dir="sideways"))


def test_read_rows_sorts_with_quoted_column():
    c = _connector(rows=[], columns=["x"])
    asyncio.run(c.read_rows("orders", limit=20, offset=40, order_by="total", order_dir="asc"))
    sql = c._conn._cursor.calls[0]
    assert '"PUBLIC"."orders"' in sql and 'ORDER BY "total" ASC' in sql
    assert "LIMIT 20 OFFSET 40" in sql


def test_count_rows_uses_count_star():
    c = _connector(rows=[(7,)], columns=["count"])
    n = asyncio.run(c.count_rows("orders"))
    assert n == 7
    assert c._conn._cursor.calls[0] == 'SELECT COUNT(*) FROM "PUBLIC"."orders"'
