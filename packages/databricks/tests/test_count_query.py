"""Tests for DatabricksConnector.count_query (SupportsQueryCount).

Pins that the result-footer can show an exact total for any user query by
wrapping it in SELECT COUNT(*) FROM (<q>) AS _c. The bug this prevents:
without count_query the footer would fall back to a "50+" estimate and
never show the real total after a console query run.
"""

import asyncio
from typing import Any

import pytest

from datalic_databricks.connector import DatabricksConnector
from datalic_db_core import SupportsQueryCount


# ---------------------------------------------------------------------------
# Stub helpers
# ---------------------------------------------------------------------------

class _StubCursor:
    """Records executed SQL and returns a canned fetchone scalar."""

    def __init__(self, scalar: int = 42):
        self._scalar = scalar
        self.queries: list[str] = []

    def execute(self, query: str, *args: Any) -> None:
        self.queries.append(query)

    def fetchone(self) -> tuple[int]:
        return (self._scalar,)

    def close(self) -> None:
        pass


class _StubConn:
    def __init__(self, cursor: _StubCursor) -> None:
        self._cursor = cursor

    def cursor(self) -> _StubCursor:
        return self._cursor


def _make_connector(scalar: int = 42) -> tuple[DatabricksConnector, _StubCursor]:
    cursor = _StubCursor(scalar=scalar)
    conn = DatabricksConnector(
        {"server_hostname": "host.databricks.com", "http_path": "/sql/1.0/x"}
    )
    conn._conn = _StubConn(cursor)
    return conn, cursor


def _run(coro):
    return asyncio.new_event_loop().run_until_complete(coro)


# ---------------------------------------------------------------------------
# Protocol compliance
# ---------------------------------------------------------------------------

class TestProtocol:
    def test_implements_supports_query_count(self):
        """DatabricksConnector satisfies SupportsQueryCount structural check."""
        conn, _ = _make_connector()
        assert isinstance(conn, SupportsQueryCount)


# ---------------------------------------------------------------------------
# SQL composition
# ---------------------------------------------------------------------------

class TestCountQuerySQL:
    def test_wraps_query_in_count_subquery(self):
        """count_query composes SELECT COUNT(*) FROM (<q>) AS _c."""
        conn, cursor = _make_connector()
        _run(conn.count_query("SELECT * FROM orders"))
        assert len(cursor.queries) == 1
        sql = cursor.queries[0]
        assert sql == "SELECT COUNT(*) FROM (SELECT * FROM orders) AS _c"

    def test_strips_trailing_semicolon(self):
        """A trailing semicolon is stripped before subquery wrapping so
        Spark SQL doesn't see ``FROM (SELECT 1;) AS _c``."""
        conn, cursor = _make_connector()
        _run(conn.count_query("SELECT id FROM events;"))
        assert cursor.queries[0] == "SELECT COUNT(*) FROM (SELECT id FROM events) AS _c"

    def test_strips_trailing_whitespace_and_newline(self):
        """Trailing space and newline characters are stripped along with semicolons."""
        conn, cursor = _make_connector()
        _run(conn.count_query("SELECT 1\n\t  "))
        assert cursor.queries[0] == "SELECT COUNT(*) FROM (SELECT 1) AS _c"

    def test_inner_limit_is_preserved_inside_subquery(self):
        """An explicit LIMIT in the user query is honored — the count
        reflects the capped result set, not the full table."""
        conn, cursor = _make_connector()
        _run(conn.count_query("SELECT * FROM sales LIMIT 100"))
        assert "SELECT * FROM sales LIMIT 100" in cursor.queries[0]
        assert cursor.queries[0].startswith("SELECT COUNT(*) FROM (")

    def test_returns_integer_from_scalar(self):
        """The scalar returned by the cursor is cast to int."""
        conn, _ = _make_connector(scalar=77)
        result = _run(conn.count_query("SELECT 1"))
        assert result == 77
        assert isinstance(result, int)


# ---------------------------------------------------------------------------
# Guard rails
# ---------------------------------------------------------------------------

class TestCountQueryGuards:
    def test_raises_for_non_string_query(self):
        """Non-string input (dict/list, Mongo-style) raises ValueError — Databricks
        requires a SQL string and there is no dict-to-SQL fallback in this connector."""
        conn, _ = _make_connector()
        with pytest.raises(ValueError, match="Databricks requires SQL query string"):
            _run(conn.count_query({"collection": "orders"}))

    def test_raises_for_list_query(self):
        conn, _ = _make_connector()
        with pytest.raises(ValueError):
            _run(conn.count_query([{"$match": {}}]))

    def test_raises_for_destructive_query(self):
        """Read-only guard fires before the cursor is touched."""
        conn, cursor = _make_connector()
        from datalic_db_core.read_only import ReadOnlyViolationError
        with pytest.raises(ReadOnlyViolationError):
            _run(conn.count_query("DROP TABLE orders"))
        assert cursor.queries == []
