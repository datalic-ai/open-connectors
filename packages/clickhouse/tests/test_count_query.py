"""count_query() counts an arbitrary query result (SupportsQueryCount).

Pins that the count wraps the user's query as a subquery (so an explicit LIMIT
is honored), composes the count SQL in ClickHouse dialect here in the driver
(not the cross-dialect caller), strips trailing semicolons, and rejects
non-string queries.
"""

from __future__ import annotations

import asyncio

import pytest

from datalic_clickhouse.connector import ClickHouseConnector


class _StubClient:
    """Records every execute() call and returns a fixed scalar count."""

    def __init__(self, return_value: int = 42) -> None:
        self.executed: list[str] = []
        self._return_value = return_value

    def execute(self, query: str, **kwargs):
        self.executed.append(query)
        return [(self._return_value,)]


def _make_connector(return_value: int = 42) -> tuple[ClickHouseConnector, _StubClient]:
    stub = _StubClient(return_value)
    c = ClickHouseConnector.__new__(ClickHouseConnector)
    c._database = "default"
    c._client = stub
    return c, stub


def _count(sql: str, return_value: int = 42) -> tuple[int, str]:
    c, stub = _make_connector(return_value)
    n = asyncio.run(c.count_query(sql))
    return n, stub.executed[0]


def test_wraps_query_as_subquery_count():
    n, sql = _count("SELECT * FROM events WHERE status = 'active'")
    assert n == 42
    assert sql == "SELECT COUNT(*) FROM (SELECT * FROM events WHERE status = 'active') AS _c"


def test_trailing_semicolon_is_stripped():
    _, sql = _count("SELECT * FROM events;")
    assert sql == "SELECT COUNT(*) FROM (SELECT * FROM events) AS _c"


def test_trailing_whitespace_and_semicolon_stripped():
    _, sql = _count("SELECT * FROM events ;  \n\t")
    assert sql == "SELECT COUNT(*) FROM (SELECT * FROM events) AS _c"


def test_own_limit_is_inside_the_count_so_total_reflects_it():
    # The user's LIMIT stays inside the subquery, so the count reflects the
    # rows the query would actually return (min(actual, limit)).
    _, sql = _count("SELECT * FROM events LIMIT 5")
    assert sql == "SELECT COUNT(*) FROM (SELECT * FROM events LIMIT 5) AS _c"


def test_non_string_dict_raises():
    c, _ = _make_connector()
    with pytest.raises(ValueError, match="SQL query string"):
        asyncio.run(c.count_query({"not": "sql"}))


def test_non_string_list_raises():
    c, _ = _make_connector()
    with pytest.raises(ValueError, match="SQL query string"):
        asyncio.run(c.count_query(["SELECT 1"]))


def test_returns_int():
    n, _ = _count("SELECT 1")
    assert isinstance(n, int)
    assert n == 42
