"""count_query() counts an arbitrary query result (SupportsQueryCount).

Pins that the count wraps the user's query as a subquery (so an explicit LIMIT
is honored), composes the count SQL in MySQL dialect here in the driver (not
the cross-dialect caller), and rejects
non-string queries.
"""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager

import pytest

from datalic_mysql.connector import MySQLConnector


class _Cur:
    """Stub aiomysql cursor — records the SQL issued and returns a fixed count."""

    def __init__(self):
        self.fetched: list[str] = []
        self.description = None

    async def execute(self, query):
        if query == "START TRANSACTION READ ONLY":
            return  # the read-only wrapper, not the composed count
        self.fetched.append(query)

    async def fetchone(self):
        return (42,)

    async def fetchall(self):
        return [(42,)]


class _Conn:
    def __init__(self, cur):
        self._cur = cur

    @asynccontextmanager
    async def cursor(self):
        yield self._cur

    async def rollback(self):
        # Every read runs in START TRANSACTION READ ONLY and ends in ROLLBACK.
        self.rolled_back = True


class _Pool:
    def __init__(self, cur):
        self._cur = cur

    @asynccontextmanager
    async def acquire(self):
        yield _Conn(self._cur)


def _count(sql: str) -> tuple[int, str]:
    """Run count_query against the stub pool; return (count, composed_sql)."""
    cur = _Cur()
    c = MySQLConnector.__new__(MySQLConnector)
    c._pool = _Pool(cur)
    n = asyncio.run(c.count_query(sql))
    return n, cur.fetched[0]


def test_wraps_query_as_subquery_count():
    """count_query wraps the user's SQL as a subquery and selects COUNT(*)."""
    n, sql = _count("SELECT * FROM orders WHERE status = 'shipped'")
    assert n == 42
    assert sql == "SELECT COUNT(*) FROM (SELECT * FROM orders WHERE status = 'shipped') AS _q"


def test_trailing_semicolon_is_stripped():
    """A trailing semicolon in the user's query is stripped before wrapping."""
    _, sql = _count("SELECT * FROM orders;")
    assert sql == "SELECT COUNT(*) FROM (SELECT * FROM orders) AS _q"


def test_own_limit_is_inside_the_count_so_total_reflects_it():
    """An explicit LIMIT in the user's query stays inside the subquery.

    This means the count reflects the rows the query would actually return
    (min(actual_rows, user_limit)), which is the behavior the result footer
    relies on to show "X of N" when the user wrote a LIMIT.
    """
    _, sql = _count("SELECT * FROM orders LIMIT 5")
    assert sql == "SELECT COUNT(*) FROM (SELECT * FROM orders LIMIT 5) AS _q"


def test_non_string_query_raises():
    """A non-string query (dict or list) raises ValueError immediately."""
    c = MySQLConnector.__new__(MySQLConnector)
    with pytest.raises(ValueError, match="SQL query string"):
        asyncio.run(c.count_query({"not": "sql"}))
