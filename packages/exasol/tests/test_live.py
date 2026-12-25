"""Live tests against a real Exasol server — opt-in.

Run with ``DATALIC_INTEGRATION=1`` and ``DATALIC_EXASOL_HOST`` (plus
``_PORT`` / ``_USER`` / ``_PASSWORD``) set. (The Exasol image needs privileged mode and 4 GB+; run it on a CI runner.) The fixture
seeds one table through the raw driver; the connector itself only reads.
"""

from __future__ import annotations

import os

import pytest

pytestmark = pytest.mark.skipif(
    os.environ.get("DATALIC_INTEGRATION") != "1" or not os.environ.get("DATALIC_EXASOL_HOST"),
    reason="live Exasol test: set DATALIC_INTEGRATION=1 and DATALIC_EXASOL_HOST",
)


def _config() -> dict:
    return {
        "host": os.environ["DATALIC_EXASOL_HOST"],
        "port": int(os.environ.get("DATALIC_EXASOL_PORT", "8563")),
        "username": os.environ.get("DATALIC_EXASOL_USER", "sys"),
        "password": os.environ.get("DATALIC_EXASOL_PASSWORD", "exasol"),
        "schema": "DATALIC_LIVE_S",
        "websocket_sslopt": {"cert_reqs": 0},
    }


@pytest.fixture(scope="module")
def seeded():
    import ssl

    import pyexasol

    cfg = _config()
    raw = pyexasol.connect(dsn=f"{cfg['host']}:{cfg['port']}", user=cfg["username"],
                           password=cfg["password"], websocket_sslopt={"cert_reqs": ssl.CERT_NONE})
    raw.execute("CREATE SCHEMA IF NOT EXISTS DATALIC_LIVE_S")
    raw.execute("CREATE OR REPLACE TABLE DATALIC_LIVE_S.DATALIC_LIVE (ID INT PRIMARY KEY, "
                "NAME VARCHAR(20), AMOUNT DECIMAL(10,2))")
    raw.execute("INSERT INTO DATALIC_LIVE_S.DATALIC_LIVE VALUES (1, 'a', 1.5), (2, 'b', 2.5), "
                "(3, NULL, 3.0)")
    raw.commit()
    yield
    raw.execute("DROP SCHEMA DATALIC_LIVE_S CASCADE")
    raw.commit()
    raw.close()


async def test_round_trip(seeded):
    from datalic_exasol import ExasolConnector

    conn = ExasolConnector(_config())
    try:
        assert await conn.test_connection()
        assert "DATALIC_LIVE" in [t["name"] for t in await conn.list_tables()]
        desc = await conn.describe_table("DATALIC_LIVE")
        assert [c.name for c in desc.columns] == ["ID", "NAME", "AMOUNT"]
        res = await conn.execute("SELECT * FROM DATALIC_LIVE ORDER BY ID", max_rows=2)
        assert res.row_count == 2 and res.truncated
        page = await conn.execute("SELECT * FROM DATALIC_LIVE", max_rows=1, order_by="ID",
                                  order_dir="desc", offset=1)
        assert page.row_count == 1
        env = await conn.analyze_column(table="DATALIC_LIVE", column="AMOUNT")
        assert env["row_count"] == 3 and env["mean"] is not None
        assert await conn.count_query("SELECT * FROM DATALIC_LIVE WHERE ID > 1") == 2
        await conn.get_database_stats()
    finally:
        await conn.disconnect()


async def test_database_blocks_a_write_that_skips_the_guard(seeded):
    """Defence in depth: the always-rollback transaction undoes the write even when the write reaches the driver
    without passing the parser guard."""
    from datalic_exasol import ExasolConnector

    conn = ExasolConnector(_config())
    try:
        try:
            await conn._query("INSERT INTO DATALIC_LIVE VALUES (99, 'x', 0)")
        except Exception:  # noqa: BLE001 — refused by the server is also a pass
            pass
        assert await conn.count_rows("DATALIC_LIVE") == 3
    finally:
        await conn.disconnect()
