"""Tests for the Valkey connector key.

Valkey is RESP-compatible, so ValkeyConnector is a thin subclass of
RedisConnector: same driver, same commands, same guards. What must
differ — and what these tests pin — is the connector identity
(``database_type="valkey"``) and the version string, which prefers
Valkey's own ``valkey_version`` INFO field over the compatibility
``redis_version`` field.

Integration tests at the bottom run against a real ``valkey/valkey``
container and are gated by the ``VALKEY_TEST_URL`` env var.
"""

import asyncio
import os
from unittest.mock import AsyncMock

import pytest

from datalic_db_core import DatabaseConnector
from datalic_redis import RedisConnector, ValkeyConnector


def _connector_with_info(cls, info: dict):
    """Build a connector whose client answers INFO with ``info``."""
    conn = cls({"host": "localhost"})
    fake_client = AsyncMock()
    fake_client.info = AsyncMock(return_value=info)
    conn._client = fake_client
    return conn


class TestValkeyVersionPreference:
    def test_prefers_valkey_version_over_redis_version(self):
        """Valkey reports both fields; the compat redis_version is pinned
        at the fork point, so the native field must win."""
        conn = _connector_with_info(
            ValkeyConnector,
            {"valkey_version": "8.1.1", "redis_version": "7.2.4"},
        )
        assert asyncio.run(conn.get_version()) == "Valkey 8.1.1"

    def test_falls_back_to_redis_version_when_valkey_field_absent(self):
        conn = _connector_with_info(
            ValkeyConnector,
            {"redis_version": "7.2.4"},
        )
        assert asyncio.run(conn.get_version()) == "Valkey 7.2.4"

    def test_unknown_when_neither_field_present(self):
        conn = _connector_with_info(ValkeyConnector, {})
        assert asyncio.run(conn.get_version()) == "Valkey unknown"

    def test_redis_connector_version_unchanged(self):
        """The version-hook refactor must not change RedisConnector output,
        even when a valkey_version field is present in INFO."""
        conn = _connector_with_info(
            RedisConnector,
            {"valkey_version": "8.1.1", "redis_version": "7.2.4"},
        )
        assert asyncio.run(conn.get_version()) == "Redis 7.2.4"

    def test_database_stats_reports_valkey_identity(self):
        """get_database_stats renders through the same version hook, so a
        Valkey connection never shows up as 'Redis <x>' in stats."""
        conn = _connector_with_info(
            ValkeyConnector,
            {
                "valkey_version": "8.1.1",
                "redis_version": "7.2.4",
                "used_memory_human": "1.0M",
                "used_memory": 1048576,
                "connected_clients": 1,
                "uptime_in_seconds": 90000,
            },
        )
        conn._client.dbsize = AsyncMock(return_value=5)
        stats = asyncio.run(conn.get_database_stats())
        assert stats.database_type == "valkey"
        assert stats.version == "Valkey 8.1.1"


BOTH_CLASSES = [
    pytest.param(RedisConnector, "redis", id="redis"),
    pytest.param(ValkeyConnector, "valkey", id="valkey"),
]


class TestSmokeBothClasses:
    """Smoke subset of the redis connector tests over both keys — the
    Valkey subclass must not diverge from Redis behavior anywhere except
    identity and version."""

    @pytest.mark.parametrize("cls, expected_type", BOTH_CLASSES)
    def test_database_type(self, cls, expected_type):
        assert cls({}).database_type == expected_type

    @pytest.mark.parametrize("cls, expected_type", BOTH_CLASSES)
    def test_is_database_connector(self, cls, expected_type):
        assert isinstance(cls({"host": "localhost"}), DatabaseConnector)

    @pytest.mark.parametrize("cls, expected_type", BOTH_CLASSES)
    def test_allow_writes_default_false(self, cls, expected_type):
        assert cls({})._allow_writes is False

    @pytest.mark.parametrize("cls, expected_type", BOTH_CLASSES)
    def test_list_tables_contract_shape(self, cls, expected_type):
        conn = cls({"host": "localhost"})
        fake_client = AsyncMock()
        fake_client.scan = AsyncMock(return_value=(0, ["user:1", "user:2", "metric"]))
        conn._client = fake_client
        tables = asyncio.run(conn.list_tables())
        assert tables == [
            {"name": "metric", "schema": None, "fully_qualified": "metric"},
            {"name": "user", "schema": None, "fully_qualified": "user"},
        ]

    @pytest.mark.parametrize("cls, expected_type", BOTH_CLASSES)
    def test_execute_read_command_normalized(self, cls, expected_type):
        """A read command returns normalized rows, and the response is
        tagged with the connector's own database_type — a Valkey response
        must not claim to be redis."""
        conn = cls({"host": "localhost"})
        fake_client = AsyncMock()
        fake_client.execute_command = AsyncMock(return_value="hello")
        conn._client = fake_client
        resp = asyncio.run(conn.execute("GET greeting"))
        assert resp.rows == [{"result": "hello"}]
        assert resp.database_type == expected_type

    @pytest.mark.parametrize("cls, expected_type", BOTH_CLASSES)
    def test_execute_blocks_writes_in_read_only_mode(self, cls, expected_type):
        conn = cls({"host": "localhost"})
        conn._client = AsyncMock()
        with pytest.raises(ValueError, match="read-only"):
            asyncio.run(conn.execute("SET k v"))

    @pytest.mark.parametrize("cls, expected_type", BOTH_CLASSES)
    def test_enforce_read_only_blocks_write_allows_read(self, cls, expected_type):
        from datalic_db_core.read_only import ReadOnlyViolationError

        conn = cls({"host": "localhost"})
        conn.enforce_read_only("GET k")  # must not raise
        with pytest.raises(ReadOnlyViolationError):
            conn.enforce_read_only("SET k v")

    def test_registry_serves_both_keys(self):
        from datalic_db_core import ConnectorRegistry

        ConnectorRegistry.reset()
        ConnectorRegistry.register("redis", RedisConnector)
        ConnectorRegistry.register("valkey", ValkeyConnector)
        redis_conn = ConnectorRegistry.create("redis", {"host": "localhost"})
        valkey_conn = ConnectorRegistry.create("valkey", {"host": "localhost"})
        assert type(redis_conn) is RedisConnector
        assert type(valkey_conn) is ValkeyConnector
        assert valkey_conn.database_type == "valkey"


VALKEY_TEST_URL = os.environ.get("VALKEY_TEST_URL")

needs_valkey = pytest.mark.skipif(
    not VALKEY_TEST_URL,
    reason="set VALKEY_TEST_URL (e.g. redis://localhost:16380/0) to run "
    "against a live valkey/valkey container",
)


@needs_valkey
class TestValkeyIntegration:
    """End-to-end against a real Valkey server (valkey/valkey image)."""

    def _run(self, coro_fn):
        async def wrapper():
            writer = ValkeyConnector({"url": VALKEY_TEST_URL, "allow_writes": True})
            reader = ValkeyConnector({"url": VALKEY_TEST_URL})
            await writer.connect()
            await reader.connect()
            try:
                return await coro_fn(writer, reader)
            finally:
                await writer.disconnect()
                await reader.disconnect()

        return asyncio.run(wrapper())

    def test_version_surfaces_valkey(self):
        async def check(writer, reader):
            version = await reader.get_version()
            assert version.startswith("Valkey ")
            assert "unknown" not in version

        self._run(check)

    def test_seed_list_and_read_back(self):
        async def check(writer, reader):
            await writer.execute("SET p7a4:greeting hello")
            tables = await reader.list_tables()
            assert {"name": "p7a4", "schema": None, "fully_qualified": "p7a4"} in tables
            resp = await reader.execute("GET p7a4:greeting")
            assert resp.rows == [{"result": "hello"}]
            assert resp.database_type == "valkey"

        self._run(check)

    def test_read_only_connector_refuses_writes(self):
        async def check(writer, reader):
            with pytest.raises(ValueError, match="read-only"):
                await reader.execute("DEL p7a4:greeting")

        self._run(check)

    def test_database_stats_valkey_version(self):
        async def check(writer, reader):
            stats = await reader.get_database_stats()
            assert stats.database_type == "valkey"
            assert stats.version.startswith("Valkey ")

        self._run(check)
