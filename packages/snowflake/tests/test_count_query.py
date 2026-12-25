"""SupportsQueryCount implementation for Snowflake.

No live warehouse — a fake cursor records the composed SQL so the
SELECT COUNT(*) FROM (<subquery>) AS _c shape can be pinned without
a server. Mirrors the stub pattern in test_query_browse.py.
"""

import asyncio

import pytest

from datalic_db_core.interfaces import SupportsQueryCount
from datalic_db_core.read_only import ReadOnlyViolationError
from datalic_snowflake.connector import SnowflakeConnector


# ---------------------------------------------------------------------------
# Minimal stubs — record SQL calls, return a fixed scalar from fetchone
# ---------------------------------------------------------------------------


class _Cursor:
    def __init__(self, scalar=0):
        self._scalar = scalar
        self.calls: list[str] = []
        self.description = None

    def execute(self, sql, *params):
        self.calls.append(sql)

    def fetchone(self):
        return (self._scalar,)

    def fetchall(self):
        return [(self._scalar,)]

    def close(self):
        pass


class _Conn:
    def __init__(self, scalar=0):
        self._cursor = _Cursor(scalar)

    def cursor(self):
        return self._cursor


def _connector(scalar=0):
    c = SnowflakeConnector.__new__(SnowflakeConnector)
    c._read_only = False
    c._schema = "PUBLIC"
    c._conn = _Conn(scalar)
    return c


# ---------------------------------------------------------------------------
# Protocol membership
# ---------------------------------------------------------------------------


def test_connector_satisfies_query_count_protocol():
    c = _connector()
    assert isinstance(c, SupportsQueryCount)


# ---------------------------------------------------------------------------
# SQL shape
# ---------------------------------------------------------------------------


def test_count_query_wraps_as_subquery():
    """count_query composes SELECT COUNT(*) FROM (<inner>) AS _c."""
    c = _connector(scalar=42)
    result = asyncio.run(c.count_query("SELECT * FROM orders"))
    assert result == 42
    sql = c._conn._cursor.calls[0]
    assert sql == "SELECT COUNT(*) FROM (SELECT * FROM orders) AS _c"


def test_count_query_strips_trailing_semicolon():
    """A trailing semicolon is stripped before subquery wrapping.

    Snowflake rejects ``SELECT COUNT(*) FROM (SELECT 1;) AS _c`` — the
    strip ensures clean composition.
    """
    c = _connector(scalar=5)
    asyncio.run(c.count_query("SELECT 1;"))
    sql = c._conn._cursor.calls[0]
    assert sql == "SELECT COUNT(*) FROM (SELECT 1) AS _c"


def test_count_query_strips_trailing_whitespace_and_semicolons():
    """Trailing whitespace + semicolons are all stripped."""
    c = _connector(scalar=3)
    asyncio.run(c.count_query("SELECT id FROM t ; \n\t"))
    sql = c._conn._cursor.calls[0]
    assert sql == "SELECT COUNT(*) FROM (SELECT id FROM t) AS _c"


def test_count_query_honors_user_limit():
    """An explicit LIMIT in the query is preserved inside the subquery.

    The count reflects only the rows the query actually returns, not the
    full table size — the subquery wrap keeps the LIMIT in place.
    """
    c = _connector(scalar=10)
    asyncio.run(c.count_query("SELECT * FROM big_table LIMIT 10"))
    sql = c._conn._cursor.calls[0]
    assert sql == "SELECT COUNT(*) FROM (SELECT * FROM big_table LIMIT 10) AS _c"


def test_count_query_returns_int():
    """Return value is always a plain int, not a Decimal or other type."""
    c = _connector(scalar=99)
    result = asyncio.run(c.count_query("SELECT 1"))
    assert isinstance(result, int)
    assert result == 99


# ---------------------------------------------------------------------------
# Guard rails
# ---------------------------------------------------------------------------


def test_count_query_raises_for_non_string():
    """Non-string query (e.g. dict for Mongo) raises ValueError.

    Snowflake is SQL-only; a dict or list input is a caller error.
    """
    c = _connector()
    with pytest.raises(ValueError, match="Snowflake requires SQL query string"):
        asyncio.run(c.count_query({"pipeline": []}))


def test_count_query_raises_for_list():
    c = _connector()
    with pytest.raises(ValueError, match="Snowflake requires SQL query string"):
        asyncio.run(c.count_query(["SELECT 1"]))


def test_count_query_blocks_destructive_sql():
    """enforce_read_only fires on a destructive statement before any DB call."""
    c = _connector()
    with pytest.raises(ReadOnlyViolationError):
        asyncio.run(c.count_query("DELETE FROM orders"))
    # No cursor call should have been made
    assert c._conn._cursor.calls == []
