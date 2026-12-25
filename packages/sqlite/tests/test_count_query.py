"""count_query() counts an arbitrary query result (SupportsQueryCount).

Pins that the count wraps the user's query as a subquery (so an explicit LIMIT
is honored), composes the count SQL in SQLite dialect here in the driver (not
the cross-dialect caller), and rejects non-string queries.

SQLite uses ANSI double-quote identifier quoting and requires every derived
table in a FROM clause to carry an alias — the alias ``_c`` is asserted below.
"""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager

import pytest

from datalic_sqlite.connector import SQLiteConnector


class _Cursor:
    """Minimal aiosqlite cursor stub for count_query tests."""

    def __init__(self, value):
        self._value = value
        self.description = [("COUNT(*)",)]

    async def fetchone(self):
        return (self._value,)


class _Conn:
    """Minimal aiosqlite connection stub that records the executed SQL."""

    def __init__(self, count_value=42):
        self.calls: list[str] = []
        self._count_value = count_value

    @asynccontextmanager
    async def execute(self, sql, *params):
        self.calls.append(sql)
        yield _Cursor(self._count_value)


def _connector(count_value: int = 42) -> tuple[SQLiteConnector, _Conn]:
    conn = _Conn(count_value)
    c = SQLiteConnector.__new__(SQLiteConnector)
    c._read_only = False
    c._conn = conn
    return c, conn


def test_wraps_query_as_subquery_count():
    """The user's SQL is wrapped in SELECT COUNT(*) FROM (...) AS _c."""
    c, conn = _connector()
    n = asyncio.run(c.count_query("SELECT * FROM orders WHERE status = 'open'"))
    assert n == 42
    assert conn.calls[0] == "SELECT COUNT(*) FROM (SELECT * FROM orders WHERE status = 'open') AS _c"


def test_trailing_semicolon_is_stripped():
    """A trailing semicolon is removed before wrapping so the SQL stays valid."""
    c, conn = _connector()
    asyncio.run(c.count_query("SELECT * FROM orders;"))
    assert conn.calls[0] == "SELECT COUNT(*) FROM (SELECT * FROM orders) AS _c"


def test_own_limit_is_inside_the_count_so_total_reflects_it():
    """A LIMIT inside the user's query stays in the subquery; count honors it.

    When the user wrote LIMIT 5, the count returns at most 5 — reflecting the
    rows the query would actually produce, not the full table size.
    """
    c, conn = _connector()
    asyncio.run(c.count_query("SELECT * FROM orders LIMIT 5"))
    assert conn.calls[0] == "SELECT COUNT(*) FROM (SELECT * FROM orders LIMIT 5) AS _c"


def test_non_string_query_raises():
    """Passing a dict or list (non-SQL) raises ValueError immediately."""
    c, _ = _connector()
    with pytest.raises(ValueError, match="SQL query string"):
        asyncio.run(c.count_query({"not": "sql"}))


def test_non_string_list_raises():
    """Passing a list raises ValueError without touching the connection."""
    c, conn = _connector()
    with pytest.raises(ValueError, match="SQL query string"):
        asyncio.run(c.count_query(["SELECT 1"]))
    assert conn.calls == [], "no SQL should reach the connection for a non-string query"
