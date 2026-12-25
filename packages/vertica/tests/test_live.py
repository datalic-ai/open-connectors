"""Live tests against a real Vertica server — opt-in.

Run with ``DATALIC_INTEGRATION=1`` and ``DATALIC_VERTICA_HOST`` (plus
``_PORT`` / ``_USER`` / ``_PASSWORD`` / ``_DATABASE``) set. (Vertica CE is ~2 GB+ and x86-64 only; run it on a CI runner.) The fixture
seeds one table through the raw driver; the connector itself only reads.
"""

from __future__ import annotations

import os

import pytest

pytestmark = pytest.mark.skipif(
    os.environ.get("DATALIC_INTEGRATION") != "1" or not os.environ.get("DATALIC_VERTICA_HOST"),
    reason="live Vertica test: set DATALIC_INTEGRATION=1 and DATALIC_VERTICA_HOST",
)


def _config() -> dict:
    return {
        "host": os.environ["DATALIC_VERTICA_HOST"],
        "port": int(os.environ.get("DATALIC_VERTICA_PORT", "5433")),
        "username": os.environ.get("DATALIC_VERTICA_USER", "dbadmin"),
        "password": os.environ.get("DATALIC_VERTICA_PASSWORD", ""),
        "database": os.environ.get("DATALIC_VERTICA_DATABASE", "VMart"),
    }


@pytest.fixture(scope="module")
def seeded():
    import vertica_python

    cfg = _config()
    raw = vertica_python.connect(host=cfg["host"], port=cfg["port"], user=cfg["username"],
                                 password=cfg["password"], database=cfg["database"])
    cur = raw.cursor()
    cur.execute("DROP TABLE IF EXISTS public.datalic_live")
    cur.execute("CREATE TABLE public.datalic_live (id INT PRIMARY KEY, name VARCHAR(20), "
                "amount NUMERIC(10,2))")
    cur.execute("INSERT INTO public.datalic_live SELECT 1, 'a', 1.5 UNION ALL "
                "SELECT 2, 'b', 2.5 UNION ALL SELECT 3, NULL, 3.0")
    raw.commit()
    yield
    cur.execute("DROP TABLE public.datalic_live")
    raw.commit()
    raw.close()


async def test_round_trip(seeded):
    from datalic_vertica import VerticaConnector

    conn = VerticaConnector(_config())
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
    """Defence in depth: the read-only session refuses the write even when the write reaches the driver
    without passing the parser guard."""
    from datalic_vertica import VerticaConnector

    conn = VerticaConnector(_config())
    try:
        try:
            await conn._query("INSERT INTO datalic_live VALUES (99, 'x', 0)")
        except Exception:  # noqa: BLE001 — refused by the server is also a pass
            pass
        assert await conn.count_rows("datalic_live") == 3
    finally:
        await conn.disconnect()
