"""Live tests against a real SAP HANA server — opt-in.

Run with ``DATALIC_INTEGRATION=1`` and ``DATALIC_SAPHANA_HOST`` (plus
``_PORT`` / ``_USER`` / ``_PASSWORD``) set. (HANA express needs 8 GB+ of RAM; run it against a remote instance.) The fixture
seeds one table through the raw driver; the connector itself only reads.
"""

from __future__ import annotations

import os

import pytest

pytestmark = pytest.mark.skipif(
    os.environ.get("DATALIC_INTEGRATION") != "1" or not os.environ.get("DATALIC_SAPHANA_HOST"),
    reason="live SAP HANA test: set DATALIC_INTEGRATION=1 and DATALIC_SAPHANA_HOST",
)


def _config() -> dict:
    return {
        "host": os.environ["DATALIC_SAPHANA_HOST"],
        "port": int(os.environ.get("DATALIC_SAPHANA_PORT", "39041")),
        "username": os.environ.get("DATALIC_SAPHANA_USER", "SYSTEM"),
        "password": os.environ.get("DATALIC_SAPHANA_PASSWORD", ""),
        "schema": os.environ.get("DATALIC_SAPHANA_SCHEMA", "DATALIC_LIVE_S"),
        "ssl_validate_certificate": False,
    }


@pytest.fixture(scope="module")
def seeded():
    from hdbcli import dbapi

    cfg = _config()
    raw = dbapi.connect(address=cfg["host"], port=cfg["port"], user=cfg["username"],
                        password=cfg["password"], encrypt=True, sslValidateCertificate=False)
    cur = raw.cursor()
    for sql in ("CREATE SCHEMA DATALIC_LIVE_S",):
        try:
            cur.execute(sql)
        except Exception:  # noqa: BLE001 — left from a previous run
            pass
    try:
        cur.execute("DROP TABLE DATALIC_LIVE_S.DATALIC_LIVE")
    except Exception:  # noqa: BLE001 — not there yet
        pass
    cur.execute("CREATE COLUMN TABLE DATALIC_LIVE_S.DATALIC_LIVE (ID INT PRIMARY KEY, "
                "NAME NVARCHAR(20), AMOUNT DECIMAL(10,2))")
    for row in ((1, "a", 1.5), (2, "b", 2.5), (3, None, 3.0)):
        cur.execute("INSERT INTO DATALIC_LIVE_S.DATALIC_LIVE VALUES (?, ?, ?)", row)
    raw.commit()
    yield
    cur.execute("DROP SCHEMA DATALIC_LIVE_S CASCADE")
    raw.commit()
    raw.close()


async def test_round_trip(seeded):
    from datalic_saphana import SapHanaConnector

    conn = SapHanaConnector(_config())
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
    """Defence in depth: the read-only transaction refuses the write even when the write reaches the driver
    without passing the parser guard."""
    from datalic_saphana import SapHanaConnector

    conn = SapHanaConnector(_config())
    try:
        try:
            await conn._query("INSERT INTO DATALIC_LIVE VALUES (99, 'x', 0)")
        except Exception:  # noqa: BLE001 — refused by the server is also a pass
            pass
        assert await conn.count_rows("DATALIC_LIVE") == 3
    finally:
        await conn.disconnect()
