"""Tests for InfluxDBConnector.count_query (SupportsQueryCount).

count_query wraps an arbitrary Flux pipeline with |> count() and sums the
per-series _value results to get the total point count — the same summation
idiom count_rows uses. No live InfluxDB connection is required; the client
is fully stubbed.
"""
from __future__ import annotations

import asyncio
from unittest.mock import MagicMock

import pytest

from datalic_influxdb.connector import InfluxDBConnector


def _run(coro):
    return asyncio.run(coro)


def _make_fake_tables(values: list[int]):
    """Build a fake query_api().query() return value.

    Each integer in ``values`` becomes one table with one record whose
    get_value() returns that integer — mirroring the Flux per-series count
    output shape.
    """
    tables = []
    for v in values:
        record = MagicMock()
        record.get_value = MagicMock(return_value=v)
        table = MagicMock()
        table.records = [record]
        tables.append(table)
    return tables


def _stub_connector(fake_values: list[int]):
    """Build a connector with a stubbed _client that captures the Flux sent."""
    conn = InfluxDBConnector.__new__(InfluxDBConnector)
    conn._org = "testorg"

    captured: dict = {}
    fake_tables = _make_fake_tables(fake_values)

    query_api = MagicMock()
    query_api.query = MagicMock(
        side_effect=lambda flux, org=None: (
            captured.__setitem__("flux", flux)  # type: ignore[func-returns-value]
            or fake_tables
        )
    )
    client = MagicMock()
    client.query_api = MagicMock(return_value=query_api)
    conn._client = client

    return conn, captured


class TestCountQuery:
    def test_sums_per_series_values(self):
        """count_query sums the per-series _value results — 40 + 2 = 42."""
        conn, _ = _stub_connector([40, 2])
        user_query = (
            'from(bucket: "metrics") |> range(start: -1h) '
            '|> filter(fn: (r) => r._measurement == "cpu")'
        )
        result = _run(conn.count_query(user_query))
        assert result == 42

    def test_flux_sent_ends_with_count(self):
        """The Flux string sent to the server ends with |> count()."""
        conn, captured = _stub_connector([5])
        user_query = (
            'from(bucket: "metrics") |> range(start: -1h) '
            '|> filter(fn: (r) => r._measurement == "cpu")'
        )
        _run(conn.count_query(user_query))
        assert captured["flux"].endswith("|> count()")

    def test_flux_sent_contains_user_pipeline(self):
        """The Flux sent to the server contains the original user pipeline."""
        conn, captured = _stub_connector([10])
        user_query = 'from(bucket: "myb") |> range(start: -30d)'
        _run(conn.count_query(user_query))
        assert 'from(bucket: "myb")' in captured["flux"]
        assert "|> range(start: -30d)" in captured["flux"]

    def test_trailing_whitespace_stripped_before_count_appended(self):
        """Trailing semicolons and whitespace in the user query are stripped
        before |> count() is appended so the Flux is syntactically valid."""
        conn, captured = _stub_connector([3])
        user_query = 'from(bucket: "b") |> range(start: -1h)  ;  '
        _run(conn.count_query(user_query))
        assert captured["flux"].endswith("|> count()")
        assert ";" not in captured["flux"]

    def test_returns_int(self):
        """Return value is always a plain int, not float or other numeric."""
        conn, _ = _stub_connector([7, 3])
        result = _run(conn.count_query('from(bucket: "b") |> range(start: -1h)'))
        assert isinstance(result, int)
        assert not isinstance(result, bool)

    def test_non_string_query_raises_value_error(self):
        """A non-string query raises ValueError — InfluxDB requires Flux strings."""
        conn, _ = _stub_connector([])
        with pytest.raises(ValueError, match="Flux query string"):
            _run(conn.count_query({"measurement": "cpu"}))

    def test_list_query_raises_value_error(self):
        """A list query raises ValueError — only str Flux is accepted."""
        conn, _ = _stub_connector([])
        with pytest.raises(ValueError, match="Flux query string"):
            _run(conn.count_query(["from(bucket: 'b')"]))

    def test_single_series_count(self):
        """Single-series result returns that series' count directly."""
        conn, _ = _stub_connector([99])
        result = _run(conn.count_query('from(bucket: "b") |> range(start: 0)'))
        assert result == 99

    def test_empty_result_returns_zero(self):
        """No series in the Flux result returns 0 (query matched nothing)."""
        conn, _ = _stub_connector([])
        result = _run(conn.count_query('from(bucket: "b") |> range(start: 0)'))
        assert result == 0
