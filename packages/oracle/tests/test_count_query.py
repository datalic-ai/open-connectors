"""count_query() counts an arbitrary query result (SupportsQueryCount).

Pins that the count wraps the user's query as a subquery (so an explicit LIMIT
is honored), composes the count SQL in Oracle dialect here in the driver (not the
cross-dialect caller), and rejects non-string queries.

Oracle-specific: the derived-table alias has no AS keyword (``(...) _c`` not
``(...) AS _c``) because Oracle does not permit AS for subquery aliases.
"""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager

import pytest

from datalic_oracle.connector import OracleConnector
from datalic_db_core import SupportsQueryCount


# ---------------------------------------------------------------------------
# Stubs — no live database required
# ---------------------------------------------------------------------------


class _StubCursor:
    def __init__(self, return_value=42):
        self.executed: list[str] = []
        self._return_value = return_value
        self.description = [("COUNT(*)",)]

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False

    def execute(self, query, params=None):
        self.executed.append(query)

    def fetchone(self):
        return (self._return_value,)


class _StubConn:
    def __init__(self, return_value=42):
        self.cursor_obj = _StubCursor(return_value)

    def cursor(self):
        return self.cursor_obj


class _StubPool:
    def __init__(self, return_value=42):
        self._conn = _StubConn(return_value)

    @asynccontextmanager
    async def acquire(self):
        yield self._conn


def _count(sql: str, *, return_value: int = 42) -> tuple[int, str]:
    """Run count_query with a stub pool; return (count, composed_sql)."""
    c = OracleConnector.__new__(OracleConnector)
    c._pool = _StubPool(return_value)
    n = asyncio.run(c.count_query(sql))
    composed = c._pool._conn.cursor_obj.executed[0]
    return n, composed


# ---------------------------------------------------------------------------
# Tests
# ---------------------------------------------------------------------------


def test_wraps_query_as_subquery_count():
    n, sql = _count("SELECT * FROM orders WHERE region = 'EMEA'")
    assert n == 42
    assert sql == "SELECT COUNT(*) FROM (SELECT * FROM orders WHERE region = 'EMEA') _c"


def test_no_as_keyword_in_subquery_alias():
    """Oracle rejects AS for a derived-table alias; the wrap must use (...) _c
    without AS. A future refactor that introduces AS breaks Oracle silently."""
    _, sql = _count("SELECT * FROM t")
    # The alias must appear without the AS keyword immediately after the closing paren
    assert ") _c" in sql
    assert ") AS _c" not in sql


def test_trailing_semicolon_is_stripped():
    _, sql = _count("SELECT * FROM orders;")
    assert sql == "SELECT COUNT(*) FROM (SELECT * FROM orders) _c"


def test_trailing_whitespace_and_semicolon_stripped():
    _, sql = _count("SELECT * FROM orders ;  \n\t")
    assert sql == "SELECT COUNT(*) FROM (SELECT * FROM orders) _c"


def test_own_limit_is_inside_the_count_so_total_reflects_it():
    # The user's FETCH/ROWNUM stays inside the subquery so the count reflects
    # the rows the query would actually return (min(actual, limit)).
    _, sql = _count("SELECT * FROM orders FETCH FIRST 5 ROWS ONLY")
    assert sql == "SELECT COUNT(*) FROM (SELECT * FROM orders FETCH FIRST 5 ROWS ONLY) _c"


def test_returns_integer():
    n, _ = _count("SELECT 1 FROM DUAL", return_value=7)
    assert n == 7
    assert isinstance(n, int)


def test_non_string_dict_raises():
    c = OracleConnector.__new__(OracleConnector)
    with pytest.raises(ValueError, match="SQL query string"):
        asyncio.run(c.count_query({"not": "sql"}))


def test_non_string_list_raises():
    c = OracleConnector.__new__(OracleConnector)
    with pytest.raises(ValueError, match="SQL query string"):
        asyncio.run(c.count_query(["SELECT 1 FROM DUAL"]))


def test_protocol_isinstance():
    """OracleConnector satisfies SupportsQueryCount after count_query is added."""
    c = OracleConnector({"username": "testuser"})
    assert isinstance(c, SupportsQueryCount)
