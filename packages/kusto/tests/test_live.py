"""Live tests against the Kusto emulator (opt-in).

Run only when ``DATALIC_INTEGRATION=1``; ``KUSTO_LIVE_URL`` is the emulator
(default ``http://localhost:8080``; start it with
``docker run -e ACCEPT_EULA=Y -p 8080:8080 mcr.microsoft.com/azuredataexplorer/kustainer-linux``,
with no container memory limit — the engine refuses queries under one).

The seed (a volatile database, a table, inline ingestion) goes through a
SEPARATE raw client; the connector under test only reads, and the test
proves it refuses management commands.
"""

from __future__ import annotations

import os

import pytest

pytestmark = [
    pytest.mark.live,
    pytest.mark.skipif(os.environ.get("DATALIC_INTEGRATION") != "1",
                       reason="live Kusto emulator test; set DATALIC_INTEGRATION=1"),
]

URL = os.environ.get("KUSTO_LIVE_URL", "http://localhost:8080")
DB = "DatalicLive"
ROWS = [
    ("2026-11-01T10:00:00Z", "INFO", "api", 12.5),
    ("2026-11-01T10:01:00Z", "ERROR", "api", 300.0),
    ("2026-11-01T10:02:00Z", "WARN", "web", 40.0),
    ("2026-11-01T10:03:00Z", "ERROR", "web", 250.0),
    ("2026-11-01T10:04:00Z", "INFO", "web", 8.0),
]


@pytest.fixture(scope="module")
def seeded():
    from azure.kusto.data import KustoClient, KustoConnectionStringBuilder

    admin = KustoClient(KustoConnectionStringBuilder.with_no_authentication(URL))
    admin.execute_mgmt("NetDefaultDB", f".create database {DB} volatile ifnotexists")
    admin.execute_mgmt(DB, ".drop table Logs ifexists")
    admin.execute_mgmt(DB, ".create table Logs (Timestamp: datetime, Level: string, Service: string, LatencyMs: real)")
    admin.execute_mgmt(DB, ".ingest inline into table Logs <| " + "\n".join(",".join(map(str, r)) for r in ROWS))
    yield
    admin.execute_mgmt(DB, ".drop table Logs ifexists")


@pytest.fixture
async def conn(seeded):
    from datalic_kusto import KustoConnector

    c = KustoConnector({"cluster": URL, "database": DB})
    yield c
    await c.disconnect()


async def test_catalog_and_queries(conn):
    assert await conn.test_connection()
    assert [t["name"] for t in await conn.list_tables()] == ["Logs"]
    d = await conn.describe_table("Logs")
    assert [c.data_type for c in d.columns] == ["datetime", "string", "string", "float"]
    res = await conn.execute("Logs | summarize n=count() by Level | order by Level asc")
    assert [(r["Level"], r["n"]) for r in res.rows] == [("ERROR", 2), ("INFO", 2), ("WARN", 1)]
    assert await conn.count_rows("Logs") == 5
    page = await conn.read_rows("Logs", limit=2, offset=1, order_by="Timestamp")
    assert [r["LatencyMs"] for r in page.rows] == [300.0, 40.0]
    env = await conn.analyze_column("Logs", "LatencyMs", where_clause="Service == 'web'")
    assert env["row_count"] == 3 and env["max"] == 250.0


async def test_management_commands_refused(conn):
    for bad in (".drop table Logs", "Logs | take 1; .drop table Logs", ".set-or-append Logs <| Logs",
                "set notruncation; Logs | take 1"):
        with pytest.raises(PermissionError):
            await conn.execute(bad)
    assert await conn.count_rows("Logs") == 5
