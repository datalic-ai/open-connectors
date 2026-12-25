"""Integration tests for the Postgres-family flavors, against real servers.

Skipped unless ``DATALIC_PG_FAMILY_INTEGRATION=1``. Expects:

- TimescaleDB on ``localhost:${TIMESCALE_PORT:-15433}`` (user postgres /
  password datalic / db datalic_test)
- CockroachDB (insecure single node) on ``localhost:${COCKROACH_PORT:-26258}``
- plain Postgres on ``localhost:${PLAINPG_PORT:-15434}`` (user postgres /
  password datalic / db datalic_test) — used both to prove the TimescaleDB
  extension check refuses a plain server, and to exercise the Supabase /
  Neon connection presets (those presets are connection-string behavior,
  not server behavior).

Start them with any TimescaleDB / CockroachDB / Postgres images mapped to
those ports; test data is created and dropped by the tests themselves.
"""

import asyncio
import os

import pytest

from datalic_db_core import (
    KILL_MODE_CANCEL,
    SupportsLocks,
    SupportsSlowQueries,
)
from datalic_postgresql import (
    CockroachDBConnector,
    NeonConnector,
    SupabaseConnector,
    TimescaleDBConnector,
)

pytestmark = pytest.mark.skipif(
    os.environ.get("DATALIC_PG_FAMILY_INTEGRATION") != "1",
    reason="set DATALIC_PG_FAMILY_INTEGRATION=1 with the docker databases up",
)

TIMESCALE_PORT = int(os.environ.get("TIMESCALE_PORT", "15433"))
COCKROACH_PORT = int(os.environ.get("COCKROACH_PORT", "26258"))
PLAINPG_PORT = int(os.environ.get("PLAINPG_PORT", "15434"))

_PG_CONFIG = {
    "host": "localhost",
    "database": "datalic_test",
    "user": "postgres",
    "password": "datalic",
    "ssl": "disable",
}


def _run(coro):
    return asyncio.new_event_loop().run_until_complete(coro)


# ---------------------------------------------------------------------------
# TimescaleDB
# ---------------------------------------------------------------------------

async def _timescale_session():
    connector = TimescaleDBConnector({**_PG_CONFIG, "port": TIMESCALE_PORT})
    await connector.connect()
    return connector


class TestTimescaleDB:
    def test_full_flow(self):
        async def flow():
            connector = await _timescale_session()
            try:
                # Seed: one hypertable, one plain table (via a raw pool
                # connection — the connector itself is read-only).
                async with connector._pool.acquire() as conn:
                    await conn.execute("DROP TABLE IF EXISTS metrics")
                    await conn.execute("DROP TABLE IF EXISTS plain_notes")
                    await conn.execute(
                        "CREATE TABLE metrics (ts timestamptz NOT NULL, value float8)"
                    )
                    await conn.execute(
                        "SELECT create_hypertable('metrics', 'ts')"
                    )
                    await conn.execute("CREATE TABLE plain_notes (id int, note text)")
                    await conn.execute(
                        "INSERT INTO metrics "
                        "SELECT now() - (i || ' minutes')::interval, i "
                        "FROM generate_series(1, 120) AS i"
                    )

                assert connector._timescaledb_version

                tables = await connector.list_tables()
                names = {t["name"] for t in tables}
                assert {"metrics", "plain_notes"} <= names

                hyper = await connector.describe_table("metrics")
                assert hyper.table_type == "HYPERTABLE"
                assert hyper.database_type == "timescaledb"
                plain = await connector.describe_table("plain_notes")
                assert plain.table_type == "TABLE"

                # time_bucket() runs through the normal read path.
                result = await connector.execute(
                    "SELECT time_bucket(INTERVAL '1 hour', ts) AS bucket, "
                    "avg(value) AS avg_value FROM metrics GROUP BY bucket "
                    "ORDER BY bucket"
                )
                assert result.row_count >= 1
                assert result.columns == ["bucket", "avg_value"]
                assert result.database_type == "timescaledb"

                with pytest.raises(ValueError):
                    await connector.execute("INSERT INTO plain_notes VALUES (1, 'x')")
            finally:
                async with connector._pool.acquire() as conn:
                    await conn.execute("DROP TABLE IF EXISTS metrics")
                    await conn.execute("DROP TABLE IF EXISTS plain_notes")
                await connector.disconnect()

        _run(flow())

    def test_plain_postgres_server_is_refused(self):
        """Connecting the TimescaleDB flavor to a server without the
        extension must fail loudly, not degrade to a plain session."""
        async def flow():
            connector = TimescaleDBConnector({**_PG_CONFIG, "port": PLAINPG_PORT})
            with pytest.raises(ConnectionError, match="timescaledb extension"):
                await connector.connect()
            assert connector._pool is None

        _run(flow())


# ---------------------------------------------------------------------------
# CockroachDB
# ---------------------------------------------------------------------------

class TestCockroachDB:
    def test_full_flow(self):
        async def flow():
            connector = CockroachDBConnector({
                "host": "localhost", "port": COCKROACH_PORT,
                "database": "defaultdb", "user": "root", "password": "",
                "ssl": "disable",
            })
            await connector.connect()
            try:
                version = await connector.get_version()
                assert "CockroachDB" in version

                async with connector._pool.acquire() as conn:
                    await conn.execute("DROP TABLE IF EXISTS crdb_items")
                    await conn.execute(
                        "CREATE TABLE crdb_items (id INT PRIMARY KEY, name STRING)"
                    )
                    await conn.execute(
                        "INSERT INTO crdb_items VALUES (1, 'a'), (2, 'b')"
                    )

                tables = await connector.list_tables()
                assert "crdb_items" in {t["name"] for t in tables}

                described = await connector.describe_table("crdb_items")
                assert {c.name for c in described.columns} == {"id", "name"}
                assert described.database_type == "cockroachdb"

                result = await connector.execute(
                    "SELECT name FROM crdb_items ORDER BY id"
                )
                assert [r["name"] for r in result.rows] == ["a", "b"]

                with pytest.raises(ValueError):
                    await connector.execute("DELETE FROM crdb_items")

                # Gated features stay gated on a live connection.
                assert not isinstance(connector, SupportsSlowQueries)
                assert not isinstance(connector, SupportsLocks)

                # Native monitoring surface works.
                running = await connector.get_running_queries()
                assert isinstance(running, list)

                # Cancelling a well-formed id that no longer exists is a
                # clean False, not a broken query.
                gone = await connector.kill_query(
                    "17e1e69a2b3c4d5e0000000000000001", mode=KILL_MODE_CANCEL
                )
                assert gone is False

                explain = await connector.explain("SELECT * FROM crdb_items")
                assert explain.plan_text

                # Overridden catalog surfaces work against the real server.
                stats = await connector.get_database_stats()
                assert "CockroachDB" in stats.version
                assert stats.table_count >= 1

                indexes = await connector.get_indexes("crdb_items")
                assert any(ix.primary for ix in indexes)

                constraints = await connector.get_constraints("crdb_items")
                assert any(c.kind == "primary_key" for c in constraints)

                ddl = await connector.get_ddl("crdb_items")
                assert "CREATE TABLE" in ddl
            finally:
                async with connector._pool.acquire() as conn:
                    await conn.execute("DROP TABLE IF EXISTS crdb_items")
                await connector.disconnect()

        _run(flow())


# ---------------------------------------------------------------------------
# Supabase / Neon presets against a plain Postgres server
# ---------------------------------------------------------------------------

class TestSupabasePresetLive:
    def test_pooler_preset_connects_and_reads(self):
        """statement_cache_size=0 must still produce a fully working
        connection (the preset only disables prepared-statement caching)."""
        async def flow():
            connector = SupabaseConnector(
                {**_PG_CONFIG, "port": PLAINPG_PORT, "pooler": True}
            )
            await connector.connect()
            try:
                result = await connector.execute("SELECT 1 AS one")
                assert result.rows == [{"one": 1}]
                assert result.database_type == "supabase"
            finally:
                await connector.disconnect()

        _run(flow())

    def test_direct_preset_connects_and_reads(self):
        async def flow():
            connector = SupabaseConnector({**_PG_CONFIG, "port": PLAINPG_PORT})
            await connector.connect()
            try:
                result = await connector.execute("SELECT 2 AS two")
                assert result.rows == [{"two": 2}]
            finally:
                await connector.disconnect()

        _run(flow())


class TestNeonPresetLive:
    def test_connect_timeout_preset_connects_and_reads(self):
        async def flow():
            connector = NeonConnector({**_PG_CONFIG, "port": PLAINPG_PORT})
            assert connector._pool_kwargs()["timeout"] == 120.0
            await connector.connect()
            try:
                result = await connector.execute("SELECT 3 AS three")
                assert result.rows == [{"three": 3}]
                assert result.database_type == "neon"
            finally:
                await connector.disconnect()

        _run(flow())
