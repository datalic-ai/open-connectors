"""execute() applies grid-driven ORDER BY / OFFSET in Postgres dialect.

The query router (cross-dialect) must not compose ORDER BY / OFFSET itself —
identifier quoting and the OFFSET spelling are dialect-specific, so the
composition lives here in the driver. These pin that:
  - order_by / order_dir / offset wrap the query and quote the column;
  - the default (no params) path is unchanged — same subquery + LIMIT n+1;
  - an out-of-vocabulary sort direction raises rather than silently passing
    a bogus token into the SQL.
"""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager

import pytest

from datalic_postgresql.connector import PostgreSQLConnector


class _StubConn:
    def __init__(self):
        self.fetched: list[str] = []

    async def execute(self, sql, *args):  # SET LOCAL statement_timeout
        return None

    async def fetch(self, query):
        self.fetched.append(query)
        return []  # empty result — we only care about the composed SQL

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


def _execute(**kwargs) -> str:
    conn = _StubConn()
    c = PostgreSQLConnector.__new__(PostgreSQLConnector)
    c._pool = _StubPool(conn)
    asyncio.run(c.execute("SELECT * FROM orders", **kwargs))
    return conn.fetched[0]


def test_order_by_and_offset_wrap_and_quote():
    sql = _execute(max_rows=50, order_by="amount", order_dir="desc", offset=100)
    assert '("SELECT * FROM orders")' not in sql  # query is embedded, not quoted as a string
    assert "SELECT * FROM (SELECT * FROM orders) AS _q" in sql
    assert 'ORDER BY "amount" DESC' in sql
    assert "OFFSET 100" in sql
    assert "LIMIT 51" in sql  # max_rows + 1 for truncation detection


def test_default_path_unchanged():
    """No sort/offset and no LIMIT in the query → same wrapper as before."""
    sql = _execute(max_rows=1000)
    assert sql == "SELECT * FROM (SELECT * FROM orders) AS _q LIMIT 1001"


def test_query_with_own_limit_is_passthrough():
    conn = _StubConn()
    c = PostgreSQLConnector.__new__(PostgreSQLConnector)
    c._pool = _StubPool(conn)
    asyncio.run(c.execute("SELECT * FROM orders LIMIT 5", max_rows=1000))
    assert conn.fetched[0] == "SELECT * FROM orders LIMIT 5"


def test_unknown_sort_direction_raises():
    with pytest.raises(ValueError, match="unknown sort direction"):
        _execute(max_rows=50, order_by="amount", order_dir="sideways")


def test_trailing_semicolon_is_stripped_before_wrap():
    """A trailing ';' on LLM-generated SQL used to become
    "SELECT * FROM (...;) AS _q LIMIT 1001" — a Postgres syntax error.
    The terminator is stripped before the subquery wrap."""
    conn = _StubConn()
    c = PostgreSQLConnector.__new__(PostgreSQLConnector)
    c._pool = _StubPool(conn)
    asyncio.run(c.execute("SELECT COUNT(*) FROM orders;", max_rows=1000))
    assert conn.fetched[0] == "SELECT * FROM (SELECT COUNT(*) FROM orders) AS _q LIMIT 1001"
