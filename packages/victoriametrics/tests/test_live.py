"""Live tests against the seeded fixture (DATALIC_INTEGRATION=1, see tests/fixtures)."""
from __future__ import annotations

import os
import time

import pytest

from datalic_victoriametrics import PromQLRefused, VictoriaMetricsConnector

pytestmark = pytest.mark.skipif(os.environ.get("DATALIC_INTEGRATION") != "1",
                                reason="needs the seeded VictoriaMetrics fixture")
URL = os.environ.get("VICTORIAMETRICS_URL", "http://127.0.0.1:58428")


@pytest.fixture
async def conn():
    c = VictoriaMetricsConnector({"url": URL, "lookback": "3h"})
    yield c
    await c.disconnect()


async def test_live_version_and_catalog(conn: VictoriaMetricsConnector) -> None:
    assert await conn.test_connection()
    names = [t["name"] for t in await conn.list_tables()]
    assert {"warehouse_temperature_celsius", "warehouse_humidity_percent", "api_requests_total",
            "api_request_duration_seconds_bucket"} <= set(names)
    cols = [c.name for c in (await conn.describe_table("api_requests_total")).columns]
    assert cols == ["route", "status", "timestamp", "value"]


async def test_live_metricsql_instant_and_range(conn: VictoriaMetricsConnector) -> None:
    r = await conn.execute('WITH (cold = warehouse_temperature_celsius{zone="cold"}) avg(cold) by (warehouse)')
    assert {x["warehouse"] for x in r.rows} == {"dub-1", "cork-2"}
    q = "histogram_quantile(0.95, sum(rate(api_request_duration_seconds_bucket[10m])) by (le, route))"
    assert len((await conn.execute(q)).rows) == 4
    now = int(time.time())
    rr = await conn.execute({"query": 'sum(rate(api_requests_total{status="500"}[5m]))',
                             "start": str(now - 3600), "end": str(now - 120), "step": "5m"})
    assert rr.row_count >= 10 and all(x["value"] is not None for x in rr.rows)


async def test_live_rows_and_profile(conn: VictoriaMetricsConnector) -> None:
    assert await conn.count_rows("warehouse_humidity_percent") == 6
    page = await conn.read_rows("warehouse_humidity_percent", 5, offset=0)
    assert page.row_count == 5 and page.truncated
    env = await conn.analyze_column("warehouse_temperature_celsius", "warehouse")
    assert env["distinct_count"] == 3 and env["top_values"][0] == {"value": "dub-1", "count": 3}
    val = await conn.analyze_column("api_requests_total", "value", where_clause='status="200"')
    assert val["row_count"] == 4 and val["min"] < val["max"]


async def test_live_refusals(conn: VictoriaMetricsConnector) -> None:
    for bad in ({"query": "up", "path": "/api/v1/admin/tsdb/delete_series"}, {"query": "up", "extra_label": "x=y"},
                "up ; x"):
        with pytest.raises(PromQLRefused):
            await conn.execute(bad)
    assert await conn.count_rows("warehouse_humidity_percent") == 6
