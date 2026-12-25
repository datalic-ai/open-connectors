"""Grid contract: execute sort/page, read_rows sort, count_rows for InfluxDB.

Flux is pipe-forward, so the grid's sort/page become native ``|> sort(...)``
and ``|> limit(n, offset)`` stages appended to the query. These tests capture
the Flux string handed to the fake query API and pin the composed pipeline.
"""
from __future__ import annotations

import asyncio
from unittest.mock import MagicMock

import pytest

from datalic_db_core import SupportsRowCount, SupportsRowRead
from datalic_influxdb import InfluxDBConnector, CAPABILITIES


def _run(coro):
    return asyncio.run(coro)


def _connector_capturing(record_specs=None):
    """Build a connector whose query_api().query() records the Flux string.

    ``record_specs`` is an optional list of per-series record value lists
    (used by count_rows, where Flux emits one ``_value`` per series).
    """
    c = InfluxDBConnector.__new__(InfluxDBConnector)
    c._bucket = "b"
    c._org = "myorg"
    captured: dict = {}

    if record_specs is None:
        tables_out = []
    else:
        tables_out = []
        for series_value in record_specs:
            rec = MagicMock(get_value=MagicMock(return_value=series_value))
            rec.values = {}
            tables_out.append(MagicMock(records=[rec]))

    def fake_query(flux, org=None):
        captured["q"] = flux
        captured["org"] = org
        return tables_out

    query_api = MagicMock()
    query_api.query = MagicMock(side_effect=fake_query)
    client = MagicMock()
    client.query_api = MagicMock(return_value=query_api)
    c._client = client
    return c, captured


class TestExecuteSortPage:
    def test_order_and_offset_append_native_flux_stages(self):
        c, captured = _connector_capturing()
        _run(c.execute(
            'from(bucket: "b")', max_rows=50,
            order_by="value", order_dir="desc", offset=100,
        ))
        assert 'sort(columns: ["value"], desc: true)' in captured["q"]
        # max_rows+1 mirrors the connector's truncation detection.
        assert "limit(n: 51, offset: 100)" in captured["q"]

    def test_default_execute_runs_query_verbatim(self):
        c, captured = _connector_capturing()
        _run(c.execute('from(bucket: "b")', max_rows=50))
        assert captured["q"] == 'from(bucket: "b")'
        assert "sort(" not in captured["q"]
        assert "offset:" not in captured["q"]

    def test_unknown_sort_direction_raises(self):
        c, _ = _connector_capturing()
        with pytest.raises(ValueError, match="unknown sort direction"):
            _run(c.execute(
                'from(bucket: "b")', order_dir="sideways", order_by="x",
            ))


class TestReadRowsSort:
    def test_read_rows_sort_asc_with_offset(self):
        c, captured = _connector_capturing()
        _run(c.read_rows(
            "cpu", limit=20, offset=40, order_by="value", order_dir="asc",
        ))
        assert 'sort(columns: ["value"], desc: false)' in captured["q"]
        assert "limit(n: 20, offset: 40)" in captured["q"]

    def test_read_rows_unknown_direction_raises(self):
        c, _ = _connector_capturing()
        with pytest.raises(ValueError, match="unknown sort direction"):
            _run(c.read_rows("cpu", limit=20, order_by="v", order_dir="up"))


class TestCountRows:
    def test_count_sums_per_series_counts(self):
        # Flux count() is per-series: two series report 4 and 3 → total 7.
        c, captured = _connector_capturing(record_specs=[4, 3])
        total = _run(c.count_rows("cpu"))
        assert total == 7
        assert 'filter(fn: (r) => r._measurement == "cpu")' in captured["q"]
        assert "count()" in captured["q"]


class TestProtocolCompliance:
    def test_supports_row_count(self):
        conn = InfluxDBConnector({"org": "myorg", "bucket": "mybucket"})
        assert isinstance(conn, SupportsRowCount)

    def test_supports_row_read(self):
        conn = InfluxDBConnector({"org": "myorg", "bucket": "mybucket"})
        assert isinstance(conn, SupportsRowRead)

    def test_capabilities_importable(self):
        assert CAPABILITIES is not None
