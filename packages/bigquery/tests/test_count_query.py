"""count_query() counts an arbitrary query result (SupportsQueryCount).

Pins that the count wraps the user's query as a BigQuery Standard SQL subquery
(so an explicit LIMIT is honored), composes the count SQL in BigQuery dialect
here in the driver (not the cross-dialect caller), and rejects non-string
queries.  The BigQuery client runs synchronous jobs via client.query().result();
the stub chains those two calls.
"""

from __future__ import annotations

import asyncio

import pytest

from datalic_bigquery.connector import BigQueryConnector


class _StubRow:
    """Minimal row whose .values() returns the count."""

    def __init__(self, count: int) -> None:
        self._count = count

    def values(self):
        return [self._count]


class _StubJob:
    """Mimics bigquery.QueryJob — only .result() is needed."""

    def __init__(self, count: int) -> None:
        self._count = count

    def result(self):
        return [_StubRow(self._count)]


class _StubClient:
    """Records every SQL string passed to .query() and returns a stub job."""

    def __init__(self, count: int = 99) -> None:
        self.queries: list[str] = []
        self._count = count

    def query(self, sql: str, **kwargs) -> _StubJob:
        self.queries.append(sql)
        return _StubJob(self._count)


def _make_connector(count: int = 99) -> tuple[BigQueryConnector, _StubClient]:
    client = _StubClient(count)
    conn = BigQueryConnector.__new__(BigQueryConnector)
    conn._client = client
    return conn, client


def test_wraps_query_as_subquery_count():
    conn, client = _make_connector(99)
    n = asyncio.run(conn.count_query("SELECT * FROM `my_dataset.orders`"))
    assert n == 99
    assert client.queries[0] == (
        "SELECT COUNT(*) FROM (SELECT * FROM `my_dataset.orders`) AS _c"
    )


def test_trailing_semicolon_is_stripped():
    conn, client = _make_connector()
    asyncio.run(conn.count_query("SELECT * FROM `my_dataset.orders`;"))
    assert client.queries[0] == (
        "SELECT COUNT(*) FROM (SELECT * FROM `my_dataset.orders`) AS _c"
    )


def test_trailing_whitespace_and_semicolon_stripped():
    conn, client = _make_connector()
    asyncio.run(conn.count_query("SELECT * FROM `my_dataset.orders` ;\n\t"))
    assert client.queries[0] == (
        "SELECT COUNT(*) FROM (SELECT * FROM `my_dataset.orders`) AS _c"
    )


def test_own_limit_is_inside_the_count_so_total_reflects_it():
    # The user's LIMIT stays inside the subquery, so the count reflects the
    # rows the query would actually return (min(actual, limit)).
    conn, client = _make_connector()
    asyncio.run(conn.count_query("SELECT * FROM `my_dataset.orders` LIMIT 5"))
    assert client.queries[0] == (
        "SELECT COUNT(*) FROM (SELECT * FROM `my_dataset.orders` LIMIT 5) AS _c"
    )


def test_returns_int():
    conn, client = _make_connector(count=7)
    result = asyncio.run(conn.count_query("SELECT id FROM `my_dataset.t`"))
    assert result == 7
    assert isinstance(result, int)


def test_non_string_dict_raises():
    conn, _ = _make_connector()
    with pytest.raises(ValueError, match="SQL query string"):
        asyncio.run(conn.count_query({"not": "sql"}))


def test_non_string_list_raises():
    conn, _ = _make_connector()
    with pytest.raises(ValueError, match="SQL query string"):
        asyncio.run(conn.count_query([{"pipeline": True}]))
