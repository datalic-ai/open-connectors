"""Live tests against a real Firebird server — opt-in.

Run with ``DATALIC_INTEGRATION=1`` and ``DATALIC_FIREBIRD_HOST`` (plus
``_PORT`` / ``_DATABASE`` / ``_USER`` / ``_PASSWORD``) set, on a host with
the Firebird client library. ``tests/docker-compose.yml`` starts a server
and runs this file from a Linux container that has the client.
"""

from __future__ import annotations

import os

import pytest

pytestmark = pytest.mark.skipif(
    os.environ.get("DATALIC_INTEGRATION") != "1" or not os.environ.get("DATALIC_FIREBIRD_HOST"),
    reason="live Firebird test: set DATALIC_INTEGRATION=1 and DATALIC_FIREBIRD_HOST",
)


def _config() -> dict:
    return {
        "host": os.environ["DATALIC_FIREBIRD_HOST"],
        "port": int(os.environ.get("DATALIC_FIREBIRD_PORT", "3050")),
        "database": os.environ.get("DATALIC_FIREBIRD_DATABASE", "/var/lib/firebird/data/test.fdb"),
        "username": os.environ.get("DATALIC_FIREBIRD_USER", "SYSDBA"),
        "password": os.environ.get("DATALIC_FIREBIRD_PASSWORD", "masterkey"),
    }


@pytest.fixture(scope="module")
def seeded():
    from firebird.driver import connect

    from datalic_firebird.session import build_dsn

    cfg = _config()
    raw = connect(build_dsn(cfg), user=cfg["username"], password=cfg["password"])
    cur = raw.cursor()
    for sql in (
        "CREATE TABLE DATALIC_LIVE (ID INT NOT NULL PRIMARY KEY, NAME VARCHAR(20), "
        "AMOUNT DECIMAL(10,2) CHECK (AMOUNT >= 0))",
        "CREATE SEQUENCE DATALIC_SEQ",
    ):
        try:
            cur.execute(sql)
            raw.commit()
        except Exception:  # noqa: BLE001 — left from a previous run
            raw.rollback()
    cur.execute("DELETE FROM DATALIC_LIVE")
    for row in ((1, "a", 1.5), (2, "b", 2.5), (3, None, 3.0)):
        cur.execute("INSERT INTO DATALIC_LIVE VALUES (?, ?, ?)", row)
    raw.commit()
    yield
    cur.execute("DROP TABLE DATALIC_LIVE")
    cur.execute("DROP SEQUENCE DATALIC_SEQ")
    raw.commit()
    raw.close()


async def test_round_trip(seeded):
    from datalic_firebird import FirebirdConnector

    conn = FirebirdConnector(_config())
    try:
        assert await conn.test_connection()
        assert (await conn.get_version()).startswith("Firebird ")
        assert "DATALIC_LIVE" in [t["name"] for t in await conn.list_tables()]
        desc = await conn.describe_table("datalic_live")
        cols = {c.name: c for c in desc.columns}
        assert list(cols) == ["ID", "NAME", "AMOUNT"]
        assert cols["ID"].primary_key and not cols["ID"].nullable
        assert cols["AMOUNT"].native_type == "DECIMAL(10,2)"
        kinds = sorted(c.kind for c in await conn.get_constraints("datalic_live"))
        assert kinds == ["check", "primary_key"]
        assert any(i.primary for i in await conn.get_indexes("datalic_live"))
        res = await conn.execute("SELECT * FROM DATALIC_LIVE ORDER BY ID", max_rows=2)
        assert res.row_count == 2 and res.truncated
        page = await conn.execute("SELECT * FROM DATALIC_LIVE", max_rows=1, order_by="ID",
                                  order_dir="desc", offset=1)
        assert page.rows[0]["ID"] == 2
        assert (await conn.read_rows("DATALIC_LIVE", limit=5, offset=1)).row_count == 2
        env = await conn.analyze_column(table="DATALIC_LIVE", column="AMOUNT")
        assert env["row_count"] == 3 and env["mean"] is not None and env["top_values"]
        env = await conn.analyze_column(table="DATALIC_LIVE", column="NAME", where_clause="ID < 3")
        assert env["row_count"] == 2
        assert await conn.count_query("SELECT * FROM DATALIC_LIVE WHERE ID > 1") == 2
        plan = await conn.explain("SELECT * FROM DATALIC_LIVE WHERE ID = 1")
        assert "PLAN" in plan.plan_text.upper()
        stats = await conn.get_database_stats()
        assert stats.table_count >= 1 and stats.total_size_bytes
        assert (await conn.get_table_stats("DATALIC_LIVE")).row_count == 3
        await conn.get_running_queries()
    finally:
        await conn.disconnect()


async def test_server_refuses_a_write_that_skips_the_guard(seeded):
    """Defence in depth: the server-side read-only transaction refuses a write
    even when it reaches the driver without passing the parser guard."""
    from datalic_firebird import FirebirdConnector

    conn = FirebirdConnector(_config())
    try:
        with pytest.raises(Exception, match="(?i)read-only|read only"):
            await conn._query("INSERT INTO DATALIC_LIVE VALUES (99, 'x', 0)")
        with pytest.raises(Exception, match="(?i)read-only|read only"):
            await conn._query("CREATE TABLE DATALIC_NOPE (A INT)")
        assert await conn.count_rows("DATALIC_LIVE") == 3
    finally:
        await conn.disconnect()
