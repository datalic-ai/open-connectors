"""Live test against a real Druid (``examples/docker-compose.yml``).

Opt-in: runs only with ``DATALIC_INTEGRATION=1``. The fixture ingests a tiny
datasource through the multi-stage-query task endpoint on a separate,
admin-side HTTP call — the connector under test stays read-only and never
sends that INSERT itself.

    docker compose -f examples/docker-compose.yml up -d
    DATALIC_INTEGRATION=1 DRUID_HOST=localhost DRUID_PORT=8888 \
        .venv/bin/python -m pytest tests/test_live.py -q
"""

from __future__ import annotations

import os
import time

import httpx
import pytest
from datalic_db_core.read_only import ReadOnlyViolationError

from datalic_druid import DruidConnector

pytestmark = pytest.mark.skipif(
    os.environ.get("DATALIC_INTEGRATION") != "1",
    reason="live Druid test: set DATALIC_INTEGRATION=1 and start examples/docker-compose.yml",
)

HOST = os.environ.get("DRUID_HOST", "localhost")
PORT = int(os.environ.get("DRUID_PORT", "8888"))
DS = "datalic_live"

_INGEST = f"""
REPLACE INTO "{DS}" OVERWRITE ALL
SELECT TIME_PARSE("ts") AS "__time", "city", "amount"
FROM TABLE(inline(
  data => ARRAY[
    '2024-01-01T00:00:00Z,hanoi,10',
    '2024-01-01T01:00:00Z,hanoi,20',
    '2024-01-02T00:00:00Z,dublin,5',
    '2024-01-03T00:00:00Z,dublin,',
    '2024-01-03T02:00:00Z,paris,7'
  ],
  format => 'csv'
)) EXTEND ("ts" VARCHAR, "city" VARCHAR, "amount" BIGINT)
PARTITIONED BY DAY
"""


@pytest.fixture(scope="module")
def ingested() -> None:
    base = f"http://{HOST}:{PORT}"
    with httpx.Client(base_url=base, timeout=60) as c:
        r = c.post("/druid/v2/sql", json={"query": f"SELECT COUNT(*) FROM \"{DS}\""})
        if r.status_code == 200 and r.json() and list(r.json()[0].values())[0] == 5:
            return
        task = c.post("/druid/v2/sql/task", json={"query": _INGEST, "context": {"maxNumTasks": 2}})
        task.raise_for_status()
        deadline = time.time() + 300
        while time.time() < deadline:
            r = c.post("/druid/v2/sql", json={"query": f"SELECT COUNT(*) AS n FROM \"{DS}\""})
            if r.status_code == 200 and r.json() and r.json()[0].get("n") == 5:
                return
            time.sleep(5)
    pytest.fail("ingestion did not become queryable in 300 s")


@pytest.fixture
async def conn(ingested):
    c = DruidConnector({"host": HOST, "port": PORT})
    yield c
    await c.disconnect()


async def test_live_end_to_end(conn):
    assert await conn.test_connection() is True
    assert (await conn.get_version()).startswith("Apache Druid ")
    assert "druid" in await conn.list_schemas()
    names = [t["name"] for t in await conn.list_tables()]
    assert DS in names

    schema = await conn.describe_table(DS)
    cols = {c.name: c for c in schema.columns}
    assert set(cols) >= {"__time", "city", "amount"}
    assert schema.row_count == 5

    r = await conn.execute(
        f'SELECT "city", SUM("amount") AS total FROM "{DS}" GROUP BY 1 ORDER BY 2 DESC',
        max_rows=2,
    )
    assert r.row_count == 2 and r.truncated is True
    assert r.rows[0] == {"city": "hanoi", "total": 30}

    page = await conn.read_rows(DS, limit=2, offset=1, order_by="__time")
    assert page.row_count == 2
    assert await conn.count_rows(DS) == 5
    assert await conn.count_query(f'SELECT * FROM "{DS}" WHERE "city" = \'dublin\'') == 2

    env = await conn.analyze_column(table=DS, column="amount", schema="druid", top_n=5)
    assert env["row_count"] == 5 and env["null_count"] == 1
    assert env["min"] == 5 and env["max"] == 20 and env["inferred_type"] == "numeric"
    city = await conn.analyze_column(table=DS, column="city", schema="druid")
    assert {t["value"] for t in city["top_values"]} == {"hanoi", "dublin", "paris"}

    stats = await conn.get_table_stats(DS)
    assert stats.row_count == 5 and stats.extra["segment_count"] >= 1
    plan = await conn.explain(f'SELECT COUNT(*) FROM "{DS}"')
    assert plan.plan_text

    with pytest.raises(ReadOnlyViolationError):
        await conn.execute(f'INSERT INTO "{DS}" SELECT * FROM "{DS}" PARTITIONED BY DAY')
    with pytest.raises(ReadOnlyViolationError):
        await conn.execute("SELECT * FROM TABLE(http(uris => ARRAY['http://example.com']))")

