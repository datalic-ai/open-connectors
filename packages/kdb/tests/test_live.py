"""Live tests against a q process you started yourself (no free kdb+ image exists for CI).

    q -p 55000 -b    # then load tests/fixtures/seed.q:  \\l tests/fixtures/seed.q
    DATALIC_INTEGRATION=1 KDB_PORT=55000 .venv/bin/python -m pytest -q tests/test_live.py
"""
from __future__ import annotations

import os

import pytest

from datalic_kdb import KdbConnector, QQueryRefused

pytestmark = pytest.mark.skipif(os.environ.get("DATALIC_INTEGRATION") != "1" or not os.environ.get("KDB_PORT"),
                                reason="needs a seeded q process (KDB_HOST / KDB_PORT)")


@pytest.fixture
async def conn():
    c = KdbConnector({"host": os.environ.get("KDB_HOST", "127.0.0.1"), "port": int(os.environ.get("KDB_PORT", 0)),
                      "username": os.environ.get("KDB_USER", ""), "password": os.environ.get("KDB_PASSWORD", "")})
    yield c
    await c.disconnect()


async def test_live_catalog_and_reads(conn: KdbConnector) -> None:
    assert (await conn.get_version()).startswith("kdb+")
    assert {"sensors", "api_latency"} <= {t["name"] for t in await conn.list_tables()}
    assert await conn.count_rows("sensors") == 360
    r = await conn.execute("select t:avg temperature by warehouse from sensors where zone=`cold")
    assert {x["warehouse"] for x in r.rows} == {"dub-1", "cork-2"}
    env = await conn.analyze_column("sensors", "zone")
    assert env["distinct_count"] == 3


async def test_live_refusal(conn: KdbConnector) -> None:
    with pytest.raises(QQueryRefused):
        await conn.execute("delete from `sensors")
