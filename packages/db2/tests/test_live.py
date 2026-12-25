"""Live tests against a real Db2 server — opt-in.

Run with ``DATALIC_INTEGRATION=1`` and ``DATALIC_DB2_HOST`` /
``DATALIC_DB2_PORT`` / ``DATALIC_DB2_DATABASE`` / ``DATALIC_DB2_USER`` /
``DATALIC_DB2_PASSWORD`` set (``tests/docker-compose.yml`` starts the
community image). The fixture seeds one table through the raw driver; the
connector itself only reads.
"""

from __future__ import annotations

import os

import pytest

pytestmark = pytest.mark.skipif(
    os.environ.get("DATALIC_INTEGRATION") != "1" or not os.environ.get("DATALIC_DB2_HOST"),
    reason="live Db2 test: set DATALIC_INTEGRATION=1 and DATALIC_DB2_HOST",
)


def _config() -> dict:
    return {
        "host": os.environ["DATALIC_DB2_HOST"],
        "port": int(os.environ.get("DATALIC_DB2_PORT", "50000")),
        "database": os.environ.get("DATALIC_DB2_DATABASE", "testdb"),
        "username": os.environ.get("DATALIC_DB2_USER", "db2inst1"),
        "password": os.environ.get("DATALIC_DB2_PASSWORD", "password"),
    }


@pytest.fixture(scope="module")
def seeded():
    import ibm_db

    from datalic_db2.session import build_connection_string

    raw = ibm_db.connect(build_connection_string(_config()), "", "")
    for sql in (
        "CREATE TABLE DATALIC_LIVE (ID INT NOT NULL PRIMARY KEY, NAME VARCHAR(20), AMOUNT DECIMAL(10,2))",
        "INSERT INTO DATALIC_LIVE VALUES (1, 'a', 1.50), (2, 'b', 2.50), (3, NULL, 3.00)",
    ):
        try:
            ibm_db.exec_immediate(raw, sql)
        except Exception:  # noqa: BLE001 — table left from a previous run
            pass
    yield
    ibm_db.exec_immediate(raw, "DROP TABLE DATALIC_LIVE")
    ibm_db.close(raw)


async def test_round_trip(seeded):
    from datalic_db2 import Db2Connector

    conn = Db2Connector(_config())
    try:
        assert await conn.test_connection()
        assert (await conn.get_version()).startswith("Db2")
        names = [t["name"] for t in await conn.list_tables()]
        assert "DATALIC_LIVE" in names
        desc = await conn.describe_table("datalic_live")
        assert [c.name for c in desc.columns] == ["ID", "NAME", "AMOUNT"]
        res = await conn.execute("SELECT * FROM DATALIC_LIVE ORDER BY ID", max_rows=2)
        assert res.row_count == 2 and res.truncated
        page = await conn.execute("SELECT * FROM DATALIC_LIVE", max_rows=1, order_by="ID",
                                  order_dir="desc", offset=1)
        assert page.rows[0]["ID"] == 2
        env = await conn.analyze_column(table="DATALIC_LIVE", column="AMOUNT")
        assert env["row_count"] == 3 and env["mean"] is not None
        assert await conn.count_query("SELECT * FROM DATALIC_LIVE WHERE ID > 1") == 2
    finally:
        await conn.disconnect()


async def test_database_undoes_a_write_that_skips_the_guard(seeded):
    """Defence in depth: the always-rollback transaction undoes a write even
    when it reaches the driver without passing the parser guard."""
    from datalic_db2 import Db2Connector

    conn = Db2Connector(_config())
    try:
        await conn._query("INSERT INTO DATALIC_LIVE VALUES (99, 'x', 0)")
        assert await conn.count_rows("DATALIC_LIVE") == 3
    finally:
        await conn.disconnect()
