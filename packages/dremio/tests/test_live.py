"""Live Dremio round trip over Arrow Flight (opt-in).

Runs only with ``DATALIC_INTEGRATION=1`` against the single-node Dremio in
``examples/docker-compose.yml``. The fixture bootstraps the first admin
user over REST (idempotent), creates a ``datalic`` space and a small view
built from ``VALUES``, then the tests drive the connector over Flight.

Env: ``DREMIO_HOST`` (localhost), ``DREMIO_REST_PORT`` (9047),
``DREMIO_FLIGHT_PORT`` (32010), ``DREMIO_USER`` / ``DREMIO_PASSWORD``.
"""

from __future__ import annotations

import os
import time

import pytest

pytestmark = pytest.mark.skipif(
    os.environ.get("DATALIC_INTEGRATION") != "1",
    reason="live Dremio test: set DATALIC_INTEGRATION=1 and start examples/docker-compose.yml",
)

HOST = os.environ.get("DREMIO_HOST", "localhost")
REST = f"http://{HOST}:{os.environ.get('DREMIO_REST_PORT', '9047')}"
FLIGHT_PORT = int(os.environ.get("DREMIO_FLIGHT_PORT", "32010"))
USER = os.environ.get("DREMIO_USER", "datalic")
PASSWORD = os.environ.get("DREMIO_PASSWORD", "datalic123")

VIEW_SQL = (
    "CREATE OR REPLACE VIEW datalic.people AS SELECT * FROM (VALUES "
    "(1, 'ann', 10.5), (2, 'bob', 20.0), (3, 'cy', NULL), (4, 'ann', 7.25)) "
    "AS t(id, name, amount)"
)


def _setup_dremio() -> None:
    """Bootstrap admin + space + view; every step tolerates 'already exists'."""
    import httpx

    deadline = time.time() + 240
    while True:
        try:
            if httpx.get(f"{REST}/apiv2/server_status", timeout=5).status_code == 200:
                break
        except httpx.HTTPError:
            pass
        if time.time() > deadline:
            raise RuntimeError("Dremio did not become ready")
        time.sleep(3)
    httpx.put(
        f"{REST}/apiv2/bootstrap/firstuser",
        headers={"Authorization": "_dremionull"},
        json={"userName": USER, "firstName": "D", "lastName": "L",
              "email": "datalic@example.invalid", "createdAt": int(time.time() * 1000),
              "password": PASSWORD},
        timeout=30,
    )
    login = httpx.post(f"{REST}/apiv2/login",
                       json={"userName": USER, "password": PASSWORD}, timeout=30)
    login.raise_for_status()
    auth = {"Authorization": f"_dremio{login.json()['token']}"}
    httpx.post(f"{REST}/api/v3/catalog", headers=auth,
               json={"entityType": "space", "name": "datalic"}, timeout=30)
    job = httpx.post(f"{REST}/api/v3/sql", headers=auth, json={"sql": VIEW_SQL}, timeout=30)
    job.raise_for_status()
    job_id = job.json()["id"]
    for _ in range(120):
        state = httpx.get(f"{REST}/api/v3/job/{job_id}", headers=auth, timeout=30).json()
        if state["jobState"] in ("COMPLETED", "FAILED", "CANCELED"):
            assert state["jobState"] == "COMPLETED", state
            return
        time.sleep(1)
    raise RuntimeError("view creation job did not finish")


@pytest.fixture(scope="module")
def dremio_ready() -> None:
    _setup_dremio()


@pytest.fixture
async def conn(dremio_ready):
    from datalic_dremio import DremioConnector

    c = DremioConnector({"host": HOST, "port": FLIGHT_PORT, "user": USER,
                         "password": PASSWORD, "schema": "datalic"})
    yield c
    await c.disconnect()


async def test_live_connect_and_version(conn):
    assert await conn.test_connection() is True
    assert (await conn.get_version()).startswith("Dremio ")


async def test_live_introspection(conn):
    assert "datalic" in await conn.list_catalogs()
    names = {t["name"]: t for t in await conn.list_tables()}
    assert names["people"]["table_type"] == "VIEW"
    assert names["people"]["fully_qualified"] == '"datalic"."people"'
    assert [v["name"] for v in await conn.list_views()] == ["people"]
    desc = await conn.describe_table("people")
    assert [c.name for c in desc.columns] == ["id", "name", "amount"]
    assert desc.table_type == "VIEW"


async def test_live_execute_preview_and_counts(conn):
    r = await conn.execute('SELECT id, name FROM datalic.people ORDER BY id', max_rows=2)
    assert r.row_count == 2 and r.truncated is True and r.rows[0] == {"id": 1, "name": "ann"}
    page = await conn.read_rows("people", limit=2, offset=1, order_by="id")
    assert [row["id"] for row in page.rows] == [2, 3]
    assert await conn.count_rows("people") == 4
    assert await conn.count_query("SELECT * FROM datalic.people WHERE name = 'ann'") == 2
    plan = await conn.explain("SELECT * FROM datalic.people")
    assert plan.plan_text


async def test_live_analyze_column(conn):
    env = await conn.analyze_column(table="people", column="name", schema="datalic")
    assert env["row_count"] == 4 and env["distinct_count"] == 3
    assert env["top_values"][0] == {"value": "ann", "count": 2}
    num = await conn.analyze_column(table="people", column="amount", schema="datalic")
    assert num["null_count"] == 1 and num["inferred_type"] == "numeric"


async def test_live_read_only_guard_refuses_ddl(conn):
    from datalic_db_core.read_only import ReadOnlyViolationError

    with pytest.raises(ReadOnlyViolationError):
        await conn.execute("DROP VIEW datalic.people")
    assert await conn.count_rows("people") == 4
