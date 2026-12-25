"""read_rows reads all-time with Flux limit(n, offset) (SupportsRowRead)."""
from __future__ import annotations
import asyncio
from datalic_influxdb.connector import InfluxDBConnector
from datalic_db_core import QueryResponse


def test_read_rows_uses_all_time_range_and_offset():
    c = InfluxDBConnector.__new__(InfluxDBConnector)
    c._bucket = "b"
    captured = {}
    async def fake_execute(query, max_rows=1000):
        captured["q"] = query
        return QueryResponse(columns=[], rows=[], row_count=0, database_type="influxdb")
    c.execute = fake_execute
    asyncio.run(c.read_rows("temps", limit=10, offset=5))
    assert "range(start: 0)" in captured["q"]
    assert "limit(n: 10, offset: 5)" in captured["q"]
    assert 'r._measurement == "temps"' in captured["q"]
