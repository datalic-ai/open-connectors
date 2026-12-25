"""``execute`` returns the data columns of a Flux result, not its annotations."""
from __future__ import annotations

import asyncio
from types import SimpleNamespace

from datalic_influxdb.connector import FLUX_ANNOTATION_COLUMNS, InfluxDBConnector


class _QueryApi:
    def __init__(self, records):
        self.records = records

    def query(self, flux, org=None):
        return [SimpleNamespace(records=[SimpleNamespace(values=v) for v in self.records])]


def test_flux_result_and_table_columns_are_dropped():
    """Every Flux record carries ``result`` ("_result") and ``table`` (0, 1, …). They reached the
    answer as data: a count of sensors was narrated as "The highest table is 0 for _result"."""
    c = InfluxDBConnector({"url": "http://localhost:8086", "org": "o", "bucket": "b", "token": "t"})
    c._client = SimpleNamespace(query_api=lambda: _QueryApi([{"result": "_result", "table": 0, "_start": 1, "sensors": 6}]))
    r = asyncio.new_event_loop().run_until_complete(c.execute('from(bucket: "b") |> range(start: -1h) |> count()'))
    assert r.rows == [{"sensors": 6}] and r.columns == ["sensors"]
    assert FLUX_ANNOTATION_COLUMNS == {"result", "table"}
