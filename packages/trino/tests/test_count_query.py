"""count_query() counts an arbitrary query result (SupportsQueryCount).

Pins that the count wraps the user's query as a subquery (so an explicit LIMIT
is honored), composes the count SQL in Trino dialect here in the driver (not
in the cross-dialect caller), strips trailing semicolons (Trino rejects them),
and rejects non-string queries.
"""

from __future__ import annotations

import asyncio

import pytest

from datalic_db_core import SupportsQueryCount
from datalic_trino.connector import TrinoConnector


def _make_connector(return_count: int = 42) -> tuple[TrinoConnector, list[str]]:
    """Build a TrinoConnector whose _run is stubbed to record SQL and return count."""
    captured: list[str] = []

    c = TrinoConnector.__new__(TrinoConnector)

    async def fake_run(sql: str) -> list[tuple]:
        captured.append(sql)
        return [(return_count,)]

    c._run = fake_run  # type: ignore[method-assign]
    return c, captured


def test_wraps_query_as_subquery_count():
    c, captured = _make_connector(7)
    n = asyncio.run(c.count_query("SELECT * FROM orders WHERE status = 'open'"))
    assert n == 7
    assert captured[0] == "SELECT COUNT(*) FROM (SELECT * FROM orders WHERE status = 'open') AS _c"


def test_trailing_semicolon_is_stripped():
    """Trino rejects a trailing semicolon in client queries — it must be stripped."""
    c, captured = _make_connector()
    asyncio.run(c.count_query("SELECT * FROM orders;"))
    assert captured[0] == "SELECT COUNT(*) FROM (SELECT * FROM orders) AS _c"


def test_trailing_whitespace_and_semicolon_are_stripped():
    c, captured = _make_connector()
    asyncio.run(c.count_query("SELECT * FROM orders ; \n\t"))
    assert captured[0] == "SELECT COUNT(*) FROM (SELECT * FROM orders) AS _c"


def test_own_limit_is_inside_the_count_so_total_reflects_it():
    # The user's LIMIT stays inside the subquery, so the count reflects the
    # rows the query actually returns (min(actual, limit)).
    c, captured = _make_connector()
    asyncio.run(c.count_query("SELECT * FROM orders LIMIT 5"))
    assert captured[0] == "SELECT COUNT(*) FROM (SELECT * FROM orders LIMIT 5) AS _c"


def test_returns_integer_from_driver_scalar():
    c, _ = _make_connector(return_count=99)
    n = asyncio.run(c.count_query("SELECT id FROM t"))
    assert n == 99
    assert isinstance(n, int)


def test_non_string_dict_raises():
    c = TrinoConnector.__new__(TrinoConnector)
    with pytest.raises(ValueError, match="SQL query string"):
        asyncio.run(c.count_query({"not": "sql"}))


def test_non_string_list_raises():
    c = TrinoConnector.__new__(TrinoConnector)
    with pytest.raises(ValueError, match="SQL query string"):
        asyncio.run(c.count_query(["SELECT 1"]))


def test_implements_supports_query_count_protocol():
    """TrinoConnector satisfies the SupportsQueryCount structural protocol."""
    c = TrinoConnector.__new__(TrinoConnector)
    assert isinstance(c, SupportsQueryCount)
