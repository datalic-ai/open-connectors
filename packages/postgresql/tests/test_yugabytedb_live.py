"""Live tests for the yugabytedb key against a real YugabyteDB node.

Opt-in: set YUGABYTEDB_TEST_PORT to the host YSQL port of a running node
seeded by ``yugabytedb/examples/seed.py`` (the suite stays green without
Docker when the variable is unset):

    docker compose -p p7wrap-yugabytedb -f yugabytedb/examples/docker-compose.yml up -d --wait
    python yugabytedb/examples/seed.py
    YUGABYTEDB_TEST_PORT=25433 .venv/bin/python -m pytest tests/test_yugabytedb_live.py -q

Optional overrides: YUGABYTEDB_TEST_HOST (127.0.0.1), YUGABYTEDB_TEST_USER
(yugabyte), YUGABYTEDB_TEST_PASSWORD (yugabyte), YUGABYTEDB_TEST_DB (yugabyte).
"""

import asyncio
import os

import pytest

from datalic_db_core import SupportsVectorSearch
from datalic_postgresql import YugabyteDBConnector

pytestmark = pytest.mark.skipif(
    not os.environ.get("YUGABYTEDB_TEST_PORT"),
    reason="set YUGABYTEDB_TEST_PORT to run YugabyteDB live tests",
)


def _config() -> dict:
    return {
        "host": os.environ.get("YUGABYTEDB_TEST_HOST", "127.0.0.1"),
        "port": int(os.environ.get("YUGABYTEDB_TEST_PORT", "5433")),
        "user": os.environ.get("YUGABYTEDB_TEST_USER", "yugabyte"),
        "password": os.environ.get("YUGABYTEDB_TEST_PASSWORD", "yugabyte"),
        "database": os.environ.get("YUGABYTEDB_TEST_DB", "yugabyte"),
        "ssl": "disable",
    }


async def _with_conn(fn):
    conn = YugabyteDBConnector(_config())
    await conn.connect()
    try:
        return await fn(conn)
    finally:
        await conn.disconnect()


def _run(fn):
    return asyncio.new_event_loop().run_until_complete(_with_conn(fn))


def test_version_label_names_yugabytedb():
    assert _run(lambda c: c.get_version()).startswith("YugabyteDB ")


def test_list_describe_execute():
    async def go(c):
        names = [t["name"] for t in await c.list_tables()]
        schema = await c.describe_table("subscriptions")
        result = await c.execute(
            "SELECT zone, count(*) AS n FROM subscriptions GROUP BY zone ORDER BY zone"
        )
        return names, schema, result

    names, schema, result = _run(go)
    assert "subscriptions" in names
    assert schema.database_type == "yugabytedb"
    assert {c.name for c in schema.columns} >= {"id", "zone", "plan", "price"}
    assert result.row_count == 3


def test_write_refused_by_guard():
    with pytest.raises(ValueError):
        _run(lambda c: c.execute("DELETE FROM subscriptions"))


def test_monitoring_surfaces_answer():
    async def go(c):
        return (
            await c.explain("SELECT * FROM subscriptions WHERE zone = 'eu-west'"),
            await c.get_table_stats("subscriptions"),
            await c.get_indexes("subscriptions"),
            await c.get_database_stats(),
            await c.get_running_queries(),
            await c.get_locks(),
            await c.get_slow_queries(),
            await c.count_rows("subscriptions"),
            await c.read_rows("subscriptions", limit=2, offset=1, order_by="id"),
        )

    plan, stats, indexes, db_stats, _running, _locks, _slow, count, page = _run(go)
    assert plan.plan_json
    assert stats.total_size_bytes is None
    assert any(i.primary for i in indexes)
    assert db_stats.database_type == "yugabytedb"
    assert count == 5
    assert page.row_count == 2


def test_pgvector_detected_when_extension_installed():
    async def go(c):
        return c.has_pgvector, isinstance(c, SupportsVectorSearch)

    has, gate = _run(go)
    assert has is gate
