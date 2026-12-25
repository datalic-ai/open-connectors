"""Live tests against a real Informix server over DRDA — opt-in.

Run with ``DATALIC_INTEGRATION=1`` and ``DATALIC_INFORMIX_HOST`` (plus
``_PORT`` / ``_DATABASE`` / ``_USER`` / ``_PASSWORD``) set;
``tests/docker-compose.yml`` starts the developer edition. The fixture
seeds one table through the raw driver; the connector itself only reads.
"""

from __future__ import annotations

import os

import pytest

pytestmark = pytest.mark.skipif(
    os.environ.get("DATALIC_INTEGRATION") != "1" or not os.environ.get("DATALIC_INFORMIX_HOST"),
    reason="live Informix test: set DATALIC_INTEGRATION=1 and DATALIC_INFORMIX_HOST",
)


def _config() -> dict:
    return {
        "host": os.environ["DATALIC_INFORMIX_HOST"],
        "port": int(os.environ.get("DATALIC_INFORMIX_PORT", "9089")),
        "database": os.environ.get("DATALIC_INFORMIX_DATABASE", "testdb"),
        "username": os.environ.get("DATALIC_INFORMIX_USER", "informix"),
        "password": os.environ.get("DATALIC_INFORMIX_PASSWORD", "in4mix"),
    }


@pytest.fixture(scope="module")
def seeded():
    import ibm_db

    from datalic_informix.session import build_connection_string

    raw = ibm_db.connect(build_connection_string(_config()), "", "")
    for sql in (
        "CREATE TABLE datalic_live (id INT NOT NULL PRIMARY KEY, name VARCHAR(20), "
        "amount DECIMAL(10,2))",
        "INSERT INTO datalic_live VALUES (1, 'a', 1.50)",
        "INSERT INTO datalic_live VALUES (2, 'b', 2.50)",
        "INSERT INTO datalic_live VALUES (3, NULL, 3.00)",
    ):
        try:
            ibm_db.exec_immediate(raw, sql)
        except Exception:  # noqa: BLE001 — table left from a previous run
            pass
    yield
    ibm_db.exec_immediate(raw, "DROP TABLE datalic_live")
    ibm_db.close(raw)


async def test_round_trip(seeded):
    from datalic_informix import InformixConnector

    conn = InformixConnector(_config())
    try:
        assert await conn.test_connection()
        assert "Informix" in await conn.get_version()
        assert "informix" in await conn.list_schemas()
        assert "datalic_live" in [t["name"] for t in await conn.list_tables()]
        desc = await conn.describe_table("datalic_live")
        cols = {c.name: c for c in desc.columns}
        assert list(cols) == ["id", "name", "amount"]
        assert cols["id"].primary_key and not cols["id"].nullable
        assert [c.kind for c in await conn.get_constraints("datalic_live")] == ["primary_key"]
        assert await conn.get_indexes("datalic_live")
        res = await conn.execute("SELECT * FROM datalic_live ORDER BY id", max_rows=2)
        assert res.row_count == 2 and res.truncated
        page = await conn.execute("SELECT * FROM datalic_live", max_rows=1, order_by="id",
                                  order_dir="desc", offset=1)
        assert page.rows[0]["id"] == 2
        rows = await conn.read_rows("datalic_live", limit=2, offset=1, order_by="id")
        assert rows.row_count == 2
        env = await conn.analyze_column(table="datalic_live", column="amount")
        assert env["row_count"] == 3 and env["mean"] is not None
        assert env["top_values"]
        assert await conn.count_query("SELECT * FROM datalic_live WHERE id > 1") == 2
        assert await conn.count_rows("datalic_live") == 3
        stats = await conn.get_database_stats()
        assert stats.table_count >= 1
        await conn.get_running_queries()
    finally:
        await conn.disconnect()


async def test_database_undoes_a_write_that_skips_the_guard(seeded):
    """Defence in depth: the always-rollback transaction undoes a write even
    when it reaches the driver without passing the parser guard."""
    from datalic_informix import InformixConnector

    conn = InformixConnector(_config())
    try:
        await conn._query("INSERT INTO datalic_live VALUES (99, 'x', 0)")
        assert await conn.count_rows("datalic_live") == 3
    finally:
        await conn.disconnect()
