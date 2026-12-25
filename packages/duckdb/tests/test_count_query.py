"""count_query() counts an arbitrary query result (SupportsQueryCount).

Pins that the count wraps the user's query as a subquery (so an explicit LIMIT
is honored), composes the count SQL in DuckDB's dialect here in the driver (not
the cross-dialect caller), strips a trailing semicolon before wrapping, and
rejects non-string queries.

DuckDB is embedded so the happy-path tests could use a real in-memory DB, but
a stub avoids spinning up a connection and is faster. The stub intercepts the
call made inside ``_run_on_cursor`` — each test replaces ``_run_on_cursor``
with a recording shim that captures the SQL executed and returns a fixed count.
"""

from __future__ import annotations

import asyncio

import pytest

from datalic_db_core import SupportsQueryCount
from datalic_duckdb.connector import DuckDBConnector


# ---------------------------------------------------------------------------
# Stub helpers
# ---------------------------------------------------------------------------

class _CaptureCursor:
    """Fake DuckDB cursor: records executed SQL, returns a fixed scalar."""

    def __init__(self, return_value: int = 42) -> None:
        self.executed: list[str] = []
        self._return_value = return_value

    def execute(self, sql: str) -> "_CaptureCursor":
        self.executed.append(sql)
        return self

    def fetchone(self) -> tuple[int]:
        return (self._return_value,)

    def close(self) -> None:
        pass


def _make_connector(return_value: int = 42) -> tuple[DuckDBConnector, _CaptureCursor]:
    """Return a DuckDBConnector wired to a stub cursor, no live DB needed."""
    cursor = _CaptureCursor(return_value)

    c = DuckDBConnector.__new__(DuckDBConnector)
    # Inject a _run_on_cursor that calls fn with our fake cursor synchronously.
    async def _stub_run_on_cursor(fn):
        return fn(cursor)

    c._run_on_cursor = _stub_run_on_cursor
    # _conn must be non-None so _run_on_cursor doesn't call connect().
    c._conn = object()  # type: ignore[assignment]
    c._read_only = False
    return c, cursor


def _run(coro):
    return asyncio.new_event_loop().run_until_complete(coro)


# ---------------------------------------------------------------------------
# Protocol membership
# ---------------------------------------------------------------------------

def test_implements_supports_query_count_protocol():
    c = DuckDBConnector({"path": ":memory:"})
    assert isinstance(c, SupportsQueryCount)


# ---------------------------------------------------------------------------
# Correct COUNT SQL composition
# ---------------------------------------------------------------------------

def test_wraps_query_as_subquery_count():
    c, cur = _make_connector()
    n = _run(c.count_query("SELECT * FROM events WHERE status = 'ok'"))
    assert n == 42
    assert cur.executed[0] == (
        "SELECT COUNT(*) FROM (SELECT * FROM events WHERE status = 'ok') AS _c"
    )


def test_trailing_semicolon_is_stripped():
    c, cur = _make_connector()
    _run(c.count_query("SELECT * FROM events;"))
    assert cur.executed[0] == "SELECT COUNT(*) FROM (SELECT * FROM events) AS _c"


def test_trailing_whitespace_and_semicolons_stripped():
    c, cur = _make_connector()
    _run(c.count_query("SELECT * FROM events ; \n\t"))
    assert cur.executed[0] == "SELECT COUNT(*) FROM (SELECT * FROM events) AS _c"


def test_own_limit_is_inside_the_count_so_total_reflects_it():
    # The user's LIMIT stays inside the subquery, so the count reflects the
    # rows the query would actually return (min(actual, limit)) — not the
    # full table size.
    c, cur = _make_connector()
    _run(c.count_query("SELECT * FROM events LIMIT 5"))
    assert cur.executed[0] == (
        "SELECT COUNT(*) FROM (SELECT * FROM events LIMIT 5) AS _c"
    )


# ---------------------------------------------------------------------------
# Non-string query rejection (DuckDB has no non-SQL wire format)
# ---------------------------------------------------------------------------

def test_non_string_dict_raises():
    c = DuckDBConnector.__new__(DuckDBConnector)
    with pytest.raises(ValueError, match="SQL query string"):
        _run(c.count_query({"pipeline": []}))


def test_non_string_list_raises():
    c = DuckDBConnector.__new__(DuckDBConnector)
    with pytest.raises(ValueError, match="SQL query string"):
        _run(c.count_query([{"$match": {}}]))
