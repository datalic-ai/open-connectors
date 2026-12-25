"""Live tests against a ksqlDB server on Kafka (opt-in).

Run only when ``DATALIC_INTEGRATION=1``; ``KSQLDB_LIVE_URL`` is the server
(default ``http://localhost:8088``). Seed statements go through a SEPARATE raw
HTTP client; the connector under test never writes, and the test proves it
refuses to.
"""

from __future__ import annotations

import os
import time

import pytest

pytestmark = [
    pytest.mark.live,
    pytest.mark.skipif(os.environ.get("DATALIC_INTEGRATION") != "1",
                       reason="live ksqlDB test; set DATALIC_INTEGRATION=1"),
]

URL = os.environ.get("KSQLDB_LIVE_URL", "http://localhost:8088")


def _admin(stmt: str) -> None:
    import httpx

    r = httpx.post(f"{URL}/ksql", json={"ksql": stmt, "streamsProperties": {"ksql.streams.auto.offset.reset": "earliest"}},
                   timeout=60)
    if r.status_code >= 400 and "does not exist" not in r.text:
        raise RuntimeError(r.text)


def _wait_for_table(timeout: float = 90) -> None:
    """Poll until the persistent query has materialized all three statuses."""
    import httpx

    end = time.monotonic() + timeout
    while time.monotonic() < end:
        r = httpx.post(f"{URL}/query-stream", json={"sql": "SELECT * FROM LIVE_BY_STATUS;"},
                       headers={"Accept": "application/vnd.ksqlapi.delimited.v1"}, timeout=30)
        if r.status_code == 200 and sum(1 for ln in r.text.splitlines() if ln.startswith("[")) >= 3:
            rows = [ln for ln in r.text.splitlines() if ln.startswith("[")]
            if sum(int(ln.rsplit(",", 1)[1].rstrip("]")) for ln in rows) >= 5:
                return
        time.sleep(1)
    raise RuntimeError("LIVE_BY_STATUS did not materialize")


@pytest.fixture(scope="module")
def seeded():
    _admin("DROP TABLE IF EXISTS LIVE_BY_STATUS DELETE TOPIC;")
    _admin("DROP STREAM IF EXISTS LIVE_ORDERS DELETE TOPIC;")
    _admin("CREATE STREAM LIVE_ORDERS (ID BIGINT KEY, STATUS STRING, AMOUNT DOUBLE) "
           "WITH (KAFKA_TOPIC='live_orders', VALUE_FORMAT='JSON', PARTITIONS=1);")
    rows = [(1, "paid", 10.0), (2, "paid", 20.0), (3, "open", None), (4, "refunded", 40.0), (5, "paid", 50.0)]
    _admin(" ".join(f"INSERT INTO LIVE_ORDERS (ID, STATUS, AMOUNT) VALUES ({i}, '{s}', {'NULL' if a is None else a});"
                    for i, s, a in rows))
    _admin("CREATE TABLE LIVE_BY_STATUS AS SELECT STATUS, COUNT(*) AS N FROM LIVE_ORDERS GROUP BY STATUS EMIT CHANGES;")
    _wait_for_table()
    yield
    _admin("DROP TABLE IF EXISTS LIVE_BY_STATUS DELETE TOPIC;")
    _admin("DROP STREAM IF EXISTS LIVE_ORDERS DELETE TOPIC;")


@pytest.fixture
async def conn(seeded):
    from datalic_ksqldb import KsqlDBConnector

    c = KsqlDBConnector({"url": URL, "push_seconds": 25})
    yield c
    await c.disconnect()


async def test_catalog_and_pull_queries(conn):
    assert await conn.test_connection()
    names = {t["name"]: t["table_type"] for t in await conn.list_tables()}
    assert names["LIVE_ORDERS"] == "STREAM" and names["LIVE_BY_STATUS"] == "TABLE"
    d = await conn.describe_table("LIVE_BY_STATUS")
    assert [c.name for c in d.columns if c.primary_key] == ["STATUS"]
    res = await conn.execute("SELECT * FROM LIVE_BY_STATUS;")
    assert {r["STATUS"]: r["N"] for r in res.rows} == {"paid": 3, "open": 1, "refunded": 1}
    assert await conn.count_rows("LIVE_ORDERS") == 5
    env = await conn.analyze_column("LIVE_ORDERS", "AMOUNT")
    assert env["null_count"] == 1 and env["max"] == 50.0


async def test_bounded_push_query(conn):
    res = await conn.execute("SELECT STATUS FROM LIVE_ORDERS EMIT CHANGES LIMIT 5;")
    assert res.row_count == 5 and res.query_type == "ksql_push"


async def test_writes_are_refused(conn):
    for bad in ("DROP STREAM LIVE_ORDERS DELETE TOPIC;", "INSERT INTO LIVE_ORDERS (ID) VALUES (9);",
                "TERMINATE ALL;", "CREATE STREAM X AS SELECT * FROM LIVE_ORDERS;"):
        with pytest.raises(PermissionError):
            await conn.execute(bad)
    assert await conn.count_rows("LIVE_ORDERS") == 5
