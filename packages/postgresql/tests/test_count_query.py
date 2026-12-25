"""count_query() counts an arbitrary query result (SupportsQueryCount).

Pins that the count wraps the user's query as a subquery (so an explicit LIMIT
is honored), composes the count SQL in Postgres dialect here in the driver (not
the cross-dialect caller), and rejects non-string queries.
"""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager

import pytest

from datalic_postgresql.connector import PostgreSQLConnector


class _StubConn:
    def __init__(self):
        self.fetched: list[str] = []

    async def fetchval(self, query):
        self.fetched.append(query)
        return 42

    def transaction(self, **kwargs):
        # Every read path opens ``conn.transaction(readonly=True)``.
        assert kwargs == {"readonly": True}

        @asynccontextmanager
        async def _tx():
            yield

        return _tx()


class _StubPool:
    def __init__(self, conn):
        self._conn = conn

    @asynccontextmanager
    async def acquire(self):
        yield self._conn


def _count(sql: str) -> tuple[int, str]:
    conn = _StubConn()
    c = PostgreSQLConnector.__new__(PostgreSQLConnector)
    c._pool = _StubPool(conn)
    n = asyncio.run(c.count_query(sql))
    return n, conn.fetched[0]


def test_wraps_query_as_subquery_count():
    n, sql = _count("SELECT * FROM orders WHERE region = 'EMEA'")
    assert n == 42
    assert sql == "SELECT COUNT(*) FROM (SELECT * FROM orders WHERE region = 'EMEA') AS _c"


def test_trailing_semicolon_is_stripped():
    _, sql = _count("SELECT * FROM orders;")
    assert sql == "SELECT COUNT(*) FROM (SELECT * FROM orders) AS _c"


def test_own_limit_is_inside_the_count_so_total_reflects_it():
    # The user's LIMIT stays inside the subquery, so the count reflects the
    # rows the query would actually return (min(actual, limit)).
    _, sql = _count("SELECT * FROM orders LIMIT 5")
    assert sql == "SELECT COUNT(*) FROM (SELECT * FROM orders LIMIT 5) AS _c"


def test_non_string_query_raises():
    c = PostgreSQLConnector.__new__(PostgreSQLConnector)
    with pytest.raises(ValueError, match="SQL query string"):
        asyncio.run(c.count_query({"not": "sql"}))
