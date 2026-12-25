"""Live tests against a real Apache Impala (opt-in).

Run only when ``DATALIC_INTEGRATION=1``; ``IMPALA_LIVE_HOST`` /
``IMPALA_LIVE_PORT`` locate an impalad's HiveServer2 port (default
127.0.0.1:21050; the Apache Impala quickstart containers work). Seed data is
written through a SEPARATE raw PyHive connection; the connector under test
never writes, and the test proves it refuses to.
"""

from __future__ import annotations

import os

import pytest

pytestmark = [
    pytest.mark.live,
    pytest.mark.skipif(os.environ.get("DATALIC_INTEGRATION") != "1",
                       reason="live Impala test; set DATALIC_INTEGRATION=1"),
]

HOST = os.environ.get("IMPALA_LIVE_HOST", "127.0.0.1")
PORT = int(os.environ.get("IMPALA_LIVE_PORT", "21050"))
DB = "datalic_live"


def _wait(cur) -> None:
    """Impala runs DML in the background; closing the operation (the next execute) cancels it."""
    import time

    from TCLIService.ttypes import TOperationState

    running = (TOperationState.INITIALIZED_STATE, TOperationState.RUNNING_STATE, TOperationState.PENDING_STATE)
    while cur.poll().operationState in running:
        time.sleep(0.2)


@pytest.fixture(scope="module")
def seeded():
    from pyhive import hive

    admin = hive.connect(host=HOST, port=PORT, username="admin", auth="NOSASL")
    cur = admin.cursor()
    for stmt in [
        f"CREATE DATABASE IF NOT EXISTS {DB}",
        f"DROP VIEW IF EXISTS {DB}.big_orders",
        f"DROP TABLE IF EXISTS {DB}.orders",
        f"CREATE TABLE {DB}.orders (id INT, region STRING, amount DOUBLE) STORED AS PARQUET",
        f"INSERT INTO {DB}.orders VALUES (1, 'n', 10.0), (2, 's', 20.0), (3, 'n', NULL), "
        f"(4, 'e', 40.0), (5, 'n', 50.0)",
        f"CREATE VIEW {DB}.big_orders AS SELECT * FROM {DB}.orders WHERE amount > 15",
    ]:
        cur.execute(stmt)
        _wait(cur)
    cur.close()
    yield
    admin.close()


@pytest.fixture
async def conn(seeded):
    from datalic_hive import ImpalaConnector

    c = ImpalaConnector({"host": HOST, "port": PORT, "user": "datalic_reader", "schema": DB})
    yield c
    await c.disconnect()


async def test_catalog_reads_and_stats(conn):
    assert await conn.test_connection()
    assert (await conn.get_version()).startswith("Apache Impala 4")
    assert DB in await conn.list_schemas()
    names = {t["name"] for t in await conn.list_tables()}
    assert {"orders", "big_orders"} <= names
    d = await conn.describe_table("orders")
    assert [c.name for c in d.columns] == ["id", "region", "amount"]
    res = await conn.execute(f"SELECT region, COUNT(*) AS n FROM {DB}.orders GROUP BY region ORDER BY region")
    assert [(r["region"], r["n"]) for r in res.rows] == [("e", 1), ("n", 3), ("s", 1)]
    page = await conn.read_rows("orders", limit=2, offset=2, order_by="id")
    assert [r["id"] for r in page.rows] == [3, 4]
    unordered = await conn.read_rows("orders", limit=2, offset=1)
    assert unordered.row_count == 2
    assert await conn.count_rows("orders") == 5
    env = await conn.analyze_column("orders", "amount")
    assert env["row_count"] == 5 and env["null_count"] == 1


async def test_writes_are_refused(conn):
    for bad in (f"INSERT INTO {DB}.orders VALUES (9, 'x', 1)", f"DROP TABLE {DB}.orders",
                f"COMPUTE STATS {DB}.orders", f"INVALIDATE METADATA {DB}.orders"):
        with pytest.raises(PermissionError):
            await conn.execute(bad)
    assert await conn.count_rows("orders") == 5
