"""Live tests against a real HiveServer2 / Spark Thrift Server (opt-in).

Run only when ``DATALIC_INTEGRATION=1``. ``HIVE_LIVE_KEY`` picks the
connector (``spark`` default, or ``hive``); ``HIVE_LIVE_HOST`` /
``HIVE_LIVE_PORT`` locate the server (see ``examples/docker-compose.*.yml``).

Seed data is written through a SEPARATE raw PyHive admin connection — the
connector under test never writes, and the test also proves it refuses to.
"""

from __future__ import annotations

import os

import pytest

pytestmark = [
    pytest.mark.live,
    pytest.mark.skipif(os.environ.get("DATALIC_INTEGRATION") != "1",
                       reason="live HiveServer2 test; set DATALIC_INTEGRATION=1"),
]

KEY = os.environ.get("HIVE_LIVE_KEY", "spark")
HOST = os.environ.get("HIVE_LIVE_HOST", "127.0.0.1")
PORT = int(os.environ.get("HIVE_LIVE_PORT", "10000"))
DB = "datalic_live"


@pytest.fixture(scope="module")
def seeded():
    from pyhive import hive

    admin = hive.connect(host=HOST, port=PORT, username="admin", auth="NONE")
    cur = admin.cursor()
    for stmt in [
        f"CREATE DATABASE IF NOT EXISTS {DB}",
        f"DROP TABLE IF EXISTS {DB}.orders",
        f"DROP VIEW IF EXISTS {DB}.big_orders",
        f"CREATE TABLE {DB}.orders (id INT, region STRING, amount DOUBLE) STORED AS PARQUET",
        f"INSERT INTO {DB}.orders VALUES (1, 'n', 10.0), (2, 's', 20.0), (3, 'n', NULL), "
        f"(4, 'e', 40.0), (5, 'n', 50.0)",
        f"CREATE VIEW {DB}.big_orders AS SELECT * FROM {DB}.orders WHERE amount > 15",
    ]:
        cur.execute(stmt)
    cur.close()
    yield
    admin.close()


@pytest.fixture
async def conn(seeded):
    from datalic_hive import HiveConnector, SparkConnector

    cls = SparkConnector if KEY == "spark" else HiveConnector
    c = cls({"host": HOST, "port": PORT, "user": "datalic_reader", "schema": DB})
    yield c
    await c.disconnect()


async def test_connect_version_and_catalogs(conn):
    assert await conn.test_connection() is True
    version = await conn.get_version()
    assert version.startswith("Apache") and "unknown" not in version
    assert await conn.list_catalogs()


async def test_introspection(conn):
    assert DB in await conn.list_schemas()
    tables = {t["name"]: t["table_type"] for t in await conn.list_tables()}
    assert tables["orders"] == "TABLE" and tables["big_orders"] == "VIEW"
    assert [v["name"] for v in await conn.list_views()] == ["big_orders"]
    s = await conn.describe_table("orders")
    assert [c.name for c in s.columns] == ["id", "region", "amount"]
    assert s.columns[2].data_type in ("float", "decimal", "number", "double")


async def test_preview_execute_paging_counts(conn):
    r = await conn.execute(f"SELECT id FROM {DB}.orders ORDER BY id", max_rows=3)
    assert [row["id"] for row in r.rows] == [1, 2, 3] and r.truncated is True
    page = await conn.execute(f"SELECT id FROM {DB}.orders", max_rows=2, order_by="id",
                              order_dir="desc", offset=1)
    assert [row["id"] for row in page.rows] == [4, 3]
    assert (await conn.read_rows("orders", limit=2, offset=2, order_by="id")).rows[0]["id"] == 3
    assert len((await conn.sample("orders", limit=2)).rows) == 2
    assert await conn.count_rows("orders") == 5
    assert await conn.count_query(f"SELECT * FROM {DB}.orders WHERE region = 'n'") == 3


async def test_analyze_column_and_stats(conn):
    env = await conn.analyze_column(table="orders", column="amount", schema=DB)
    assert env["row_count"] == 5 and env["null_count"] == 1
    assert env["min"] == 10.0 and env["max"] == 50.0 and env["mean"] == 30.0
    assert env["stddev"] is not None
    region = await conn.analyze_column(table="orders", column="region", top_n=3, schema=DB)
    assert region["top_values"][0] == {"value": "n", "count": 3}
    st = await conn.get_table_stats("orders")
    assert st.row_count == 5
    db = await conn.get_database_stats()
    assert db.table_count >= 2


async def test_explain_and_refusals(conn):
    from datalic_db_core.read_only import ReadOnlyViolationError

    plan = await conn.explain(f"SELECT * FROM {DB}.orders WHERE id = 1")
    assert plan.plan_text
    for sql in [f"INSERT INTO {DB}.orders VALUES (9, 'x', 1.0)",
                f"DROP TABLE {DB}.orders",
                "SELECT reflect('java.lang.System', 'currentTimeMillis')"]:
        with pytest.raises(ReadOnlyViolationError):
            await conn.execute(sql)
    assert await conn.count_rows("orders") == 5
