"""Live Firebolt smoke test — opt-in, managed service only.

Runs only when ``DATALIC_FIREBOLT_LIVE=1`` and the service-account
credentials are in the environment:

    FIREBOLT_CLIENT_ID, FIREBOLT_CLIENT_SECRET, FIREBOLT_ACCOUNT,
    FIREBOLT_DATABASE, FIREBOLT_ENGINE   (optional: FIREBOLT_API_ENDPOINT)

Skips cleanly otherwise. Read-only: it introspects and runs SELECTs only.
"""

from __future__ import annotations

import os

import pytest

from datalic_firebolt import FireboltConnector

_REQUIRED = ("FIREBOLT_CLIENT_ID", "FIREBOLT_CLIENT_SECRET", "FIREBOLT_ACCOUNT",
             "FIREBOLT_DATABASE", "FIREBOLT_ENGINE")

pytestmark = pytest.mark.skipif(
    os.environ.get("DATALIC_FIREBOLT_LIVE") != "1"
    or any(not os.environ.get(k) for k in _REQUIRED),
    reason="live Firebolt test: set DATALIC_FIREBOLT_LIVE=1 and FIREBOLT_* credentials",
)


@pytest.fixture
async def conn():
    c = FireboltConnector({
        "client_id": os.environ.get("FIREBOLT_CLIENT_ID"),
        "client_secret": os.environ.get("FIREBOLT_CLIENT_SECRET"),
        "account_name": os.environ.get("FIREBOLT_ACCOUNT"),
        "database": os.environ.get("FIREBOLT_DATABASE"),
        "engine_name": os.environ.get("FIREBOLT_ENGINE"),
        "api_endpoint": os.environ.get("FIREBOLT_API_ENDPOINT") or None,
    })
    yield c
    await c.disconnect()


async def test_live_roundtrip(conn):
    assert await conn.test_connection() is True
    assert (await conn.get_version()).startswith("Firebolt")
    assert await conn.list_catalogs()
    schemas = await conn.list_schemas()
    assert "information_schema" in schemas
    r = await conn.execute("SELECT 1 AS one, 'a' AS two")
    assert r.rows == [{"one": 1, "two": "a"}]
    tables = await conn.list_tables()
    if tables:
        t = tables[0]["name"]
        desc = await conn.describe_table(t)
        assert desc.columns
        assert (await conn.sample(t, limit=2)).row_count <= 2
        env = await conn.analyze_column(table=t, column=desc.columns[0].name,
                                        schema=tables[0]["schema"])
        assert env["row_count"] >= 0
