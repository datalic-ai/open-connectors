"""Live tests against the seeded fixture (DATALIC_INTEGRATION=1, see tests/fixtures)."""
from __future__ import annotations

import os
import time

import pytest

from datalic_prometheus import PrometheusConnector, PromQLRefused

pytestmark = pytest.mark.skipif(os.environ.get("DATALIC_INTEGRATION") != "1",
                                reason="needs the seeded Prometheus fixture")
URL = os.environ.get("PROMETHEUS_URL", "http://127.0.0.1:59090")


@pytest.fixture
async def conn():
    c = PrometheusConnector({"url": URL})
    yield c
    await c.disconnect()


async def test_live_version_and_catalog(conn: PrometheusConnector) -> None:
    assert (await conn.get_version()).startswith("Prometheus 3.")
    names = {t["name"]: t for t in await conn.list_tables()}
    assert {"warehouse_temperature_celsius", "api_requests_total", "up"} <= set(names)
    assert names["warehouse_temperature_celsius"]["metric_type"] == "gauge"
    cols = [c.name for c in (await conn.describe_table("warehouse_temperature_celsius")).columns]
    assert {"warehouse", "zone", "job", "timestamp", "value"} <= set(cols)


async def test_live_instant_and_range(conn: PrometheusConnector) -> None:
    r = await conn.execute('sum by (warehouse) (warehouse_temperature_celsius{zone="cold"})')
    assert {x["warehouse"] for x in r.rows} == {"dub-1", "cork-2"}
    q = 'histogram_quantile(0.95, sum by (le, route) (api_request_duration_seconds_bucket))'
    assert len((await conn.execute(q)).rows) == 4
    now = int(time.time())
    rr = await conn.execute({"query": "up", "start": str(now - 20), "end": str(now), "step": "5s"})
    assert rr.row_count >= 2


async def test_live_rows_and_profile(conn: PrometheusConnector) -> None:
    assert await conn.count_rows("warehouse_temperature_celsius") == 6
    page = await conn.read_rows("warehouse_temperature_celsius", 4, offset=4)
    assert page.row_count == 2 and page.total_row_count == 6
    env = await conn.analyze_column("warehouse_temperature_celsius", "zone")
    assert env["distinct_count"] == 3 and env["top_values"][0] == {"value": "ambient", "count": 3}
    val = await conn.analyze_column("warehouse_temperature_celsius", "value", where_clause='zone="cold"')
    assert val["min"] == 3.5 and val["max"] == 4.1 and val["row_count"] == 2


async def test_live_refusals(conn: PrometheusConnector) -> None:
    with pytest.raises(PromQLRefused):
        await conn.execute({"query": "up", "path": "/api/v1/admin/tsdb/delete_series"})
    with pytest.raises(PromQLRefused):
        await conn.execute("up; drop")
    assert await conn.count_rows("warehouse_temperature_celsius") == 6
