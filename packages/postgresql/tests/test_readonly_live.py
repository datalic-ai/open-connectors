"""Live proof that Postgres itself refuses a write on the connector's read path.

The parser guard is the first layer; the second is that every read runs in
a ``READ ONLY`` transaction. These tests switch the parser guard off and
send a data-modifying CTE straight to a real server, to show the database
refuses it on its own — the property that holds even if the parser ever
misses a new write shape.

Skipped unless ``DATALIC_INTEGRATION=1``. Defaults match a seeded test
Postgres (``localhost:55433``, user/password ``datalic``, db ``shop``);
override with ``PG_HOST`` / ``PG_PORT`` / ``PG_USER`` / ``PG_PASSWORD`` /
``PG_DATABASE``. The probe table is created and dropped by the test.
"""

from __future__ import annotations

import asyncio
import os
from types import SimpleNamespace

import asyncpg
import pytest

import datalic_postgresql.connector as pg_connector
from datalic_postgresql import PostgreSQLConnector

pytestmark = pytest.mark.skipif(
    os.environ.get("DATALIC_INTEGRATION") != "1",
    reason="set DATALIC_INTEGRATION=1 with the test Postgres up",
)

_CONFIG = {
    "host": os.environ.get("PG_HOST", "localhost"),
    "port": int(os.environ.get("PG_PORT", "55433")),
    "user": os.environ.get("PG_USER", "datalic"),
    "password": os.environ.get("PG_PASSWORD", "datalic"),
    "database": os.environ.get("PG_DATABASE", "shop"),
    "ssl": "disable",
    "min_pool_size": 1,
    "max_pool_size": 2,
}
_PROBE = "datalic_readonly_probe"


def _run(coro):
    return asyncio.new_event_loop().run_until_complete(coro)


async def _admin(sql: str):
    conn = await asyncpg.connect(
        host=_CONFIG["host"], port=_CONFIG["port"], user=_CONFIG["user"],
        password=_CONFIG["password"], database=_CONFIG["database"], ssl=False,
    )
    try:
        return await conn.fetch(sql)
    finally:
        await conn.close()


@pytest.fixture
def probe_table():
    _run(_admin(f"DROP TABLE IF EXISTS {_PROBE}"))
    _run(_admin(f"CREATE TABLE {_PROBE} (id int)"))
    _run(_admin(f"INSERT INTO {_PROBE} VALUES (1), (2), (3)"))
    yield
    _run(_admin(f"DROP TABLE IF EXISTS {_PROBE}"))


async def _execute(sql: str):
    c = PostgreSQLConnector(dict(_CONFIG))
    await c.connect()
    try:
        return await c.execute(sql, max_rows=10)
    finally:
        await c.disconnect()


def test_database_refuses_writable_cte_when_parser_guard_is_bypassed(probe_table, monkeypatch):
    # Turn the parser layer off so only the database stands in the way.
    monkeypatch.setattr(
        pg_connector, "_enforce_pg_read_only",
        lambda query: SimpleNamespace(has_row_limit=True),
    )
    with pytest.raises(ValueError, match="read-only transaction"):
        _run(_execute(f"WITH d AS (DELETE FROM {_PROBE} RETURNING *) SELECT * FROM d"))
    rows = _run(_admin(f"SELECT count(*) AS n FROM {_PROBE}"))
    assert rows[0]["n"] == 3  # nothing was deleted


def test_database_refuses_side_effect_function_when_parser_guard_is_bypassed(monkeypatch):
    monkeypatch.setattr(
        pg_connector, "_enforce_pg_read_only",
        lambda query: SimpleNamespace(has_row_limit=True),
    )
    # nextval writes sequence state; READ ONLY refuses it.
    _run(_admin("CREATE SEQUENCE IF NOT EXISTS datalic_readonly_probe_seq"))
    try:
        with pytest.raises(ValueError, match="read-only transaction"):
            _run(_execute("SELECT nextval('datalic_readonly_probe_seq')"))
    finally:
        _run(_admin("DROP SEQUENCE IF EXISTS datalic_readonly_probe_seq"))


def test_parser_guard_refuses_writable_cte_before_the_database(probe_table):
    with pytest.raises(ValueError, match="DELETE is not allowed"):
        _run(_execute(f"WITH d AS (DELETE FROM {_PROBE} RETURNING *) SELECT * FROM d"))
    rows = _run(_admin(f"SELECT count(*) AS n FROM {_PROBE}"))
    assert rows[0]["n"] == 3


def test_reads_still_work_inside_the_read_only_transaction(probe_table):
    resp = _run(_execute(f"SELECT id FROM {_PROBE} ORDER BY id"))
    assert [r["id"] for r in resp.rows] == [1, 2, 3]
