"""count_query() counts an arbitrary query result (SupportsQueryCount).

Pins that the count wraps the user's query as a T-SQL derived table (so an
explicit TOP or OFFSET/FETCH in the query is honored), composes the count SQL
in SQL Server dialect here in the driver, and rejects non-string queries.
"""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager

import pytest

from datalic_sqlserver.connector import SQLServerConnector


class _StubCursor:
    def __init__(self):
        self.executed: list[str] = []
        self._row = (42,)

    async def execute(self, query: str) -> None:
        self.executed.append(query)

    async def fetchone(self):
        return self._row

    async def __aenter__(self):
        return self

    async def __aexit__(self, *args):
        pass


class _StubConn:
    def __init__(self):
        self.cursor_obj = _StubCursor()

    def cursor(self):
        return self.cursor_obj


class _StubPool:
    def __init__(self, conn: _StubConn):
        self._conn = conn

    @asynccontextmanager
    async def acquire(self):
        yield self._conn


def _count(sql: str) -> tuple[int, str]:
    """Run count_query against a stub pool; return (count, composed_sql)."""
    stub_conn = _StubConn()
    c = SQLServerConnector.__new__(SQLServerConnector)
    c._pool = _StubPool(stub_conn)
    n = asyncio.run(c.count_query(sql))
    return n, stub_conn.cursor_obj.executed[0]


def test_wraps_query_as_derived_table_count():
    n, sql = _count("SELECT * FROM orders WHERE status = 'open'")
    assert n == 42
    assert sql == "SELECT COUNT(*) FROM (SELECT * FROM orders WHERE status = 'open') AS _c"


def test_trailing_semicolon_is_stripped():
    _, sql = _count("SELECT * FROM orders;")
    assert sql == "SELECT COUNT(*) FROM (SELECT * FROM orders) AS _c"


def test_trailing_whitespace_and_newline_stripped():
    _, sql = _count("SELECT * FROM orders  \n\t")
    assert sql == "SELECT COUNT(*) FROM (SELECT * FROM orders) AS _c"


def test_own_top_is_inside_the_count_so_total_reflects_it():
    # A user query with an explicit TOP clause stays inside the derived table,
    # so the count returns min(actual, TOP n) rather than the full table total.
    _, sql = _count("SELECT TOP 5 * FROM orders")
    assert sql == "SELECT COUNT(*) FROM (SELECT TOP 5 * FROM orders) AS _c"


def test_non_string_query_raises():
    c = SQLServerConnector.__new__(SQLServerConnector)
    with pytest.raises(ValueError, match="SQL Server requires SQL query string"):
        asyncio.run(c.count_query({"not": "sql"}))


def test_non_string_list_raises():
    c = SQLServerConnector.__new__(SQLServerConnector)
    with pytest.raises(ValueError, match="SQL Server requires SQL query string"):
        asyncio.run(c.count_query(["SELECT 1"]))
