"""Live tests against a real Teradata server — opt-in.

Run with ``DATALIC_INTEGRATION=1`` and ``DATALIC_TERADATA_HOST`` (plus
``_PORT`` / ``_USER`` / ``_PASSWORD`` / ``_DATABASE``) set. (There is no Teradata container image; use a ClearScape Analytics or VantageCloud environment.) The fixture
seeds one table through the raw driver; the connector itself only reads.
"""

from __future__ import annotations

import os

import pytest

pytestmark = pytest.mark.skipif(
    os.environ.get("DATALIC_INTEGRATION") != "1" or not os.environ.get("DATALIC_TERADATA_HOST"),
    reason="live Teradata test: set DATALIC_INTEGRATION=1 and DATALIC_TERADATA_HOST",
)


def _config() -> dict:
    return {
        "host": os.environ["DATALIC_TERADATA_HOST"],
        "port": int(os.environ.get("DATALIC_TERADATA_PORT", "1025")),
        "username": os.environ.get("DATALIC_TERADATA_USER", "demo_user"),
        "password": os.environ.get("DATALIC_TERADATA_PASSWORD", ""),
        "database": os.environ.get("DATALIC_TERADATA_DATABASE", "demo_user"),
    }


@pytest.fixture(scope="module")
def seeded():
    import teradatasql

    cfg = _config()
    raw = teradatasql.connect(host=cfg["host"], dbs_port=str(cfg["port"]), user=cfg["username"],
                              password=cfg["password"])
    cur = raw.cursor()
    try:
        cur.execute(f"DROP TABLE {cfg['database']}.datalic_live")
    except Exception:  # noqa: BLE001 — not there yet
        pass
    cur.execute(f"CREATE TABLE {cfg['database']}.datalic_live (id INT NOT NULL PRIMARY KEY, "
                "name VARCHAR(20), amount DECIMAL(10,2))")
    for row in ((1, "a", 1.5), (2, "b", 2.5), (3, None, 3.0)):
        cur.execute(f"INSERT INTO {cfg['database']}.datalic_live VALUES (?, ?, ?)", row)
    yield
    cur.execute(f"DROP TABLE {cfg['database']}.datalic_live")
    raw.close()


async def test_round_trip(seeded):
    from datalic_teradata import TeradataConnector

    conn = TeradataConnector(_config())
    try:
        assert await conn.test_connection()
        assert "datalic_live" in [t["name"] for t in await conn.list_tables()]
        desc = await conn.describe_table("datalic_live")
        assert [c.name for c in desc.columns] == ["id", "name", "amount"]
        res = await conn.execute("SELECT * FROM datalic_live ORDER BY id", max_rows=2)
        assert res.row_count == 2 and res.truncated
        page = await conn.execute("SELECT * FROM datalic_live", max_rows=1, order_by="id",
                                  order_dir="desc", offset=1)
        assert page.row_count == 1
        env = await conn.analyze_column(table="datalic_live", column="amount")
        assert env["row_count"] == 3 and env["mean"] is not None
        assert await conn.count_query("SELECT * FROM datalic_live WHERE id > 1") == 2
        await conn.get_database_stats()
    finally:
        await conn.disconnect()


async def test_database_blocks_a_write_that_skips_the_guard(seeded):
    """Defence in depth: the always-rollback transaction undoes the write even when the write reaches the driver
    without passing the parser guard."""
    from datalic_teradata import TeradataConnector

    conn = TeradataConnector(_config())
    try:
        try:
            await conn._query("INSERT INTO datalic_live VALUES (99, 'x', 0)")
        except Exception:  # noqa: BLE001 — refused by the server is also a pass
            pass
        assert await conn.count_rows("datalic_live") == 3
    finally:
        await conn.disconnect()
