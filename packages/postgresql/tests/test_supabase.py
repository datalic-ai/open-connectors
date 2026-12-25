"""Unit tests for the Supabase flavor (mocked asyncpg).

The Supabase preset is connection-string behavior, not server behavior:
through the pooler (pgbouncer transaction mode) prepared statements break,
so asyncpg's statement cache must be disabled on the actual create_pool
call. Direct connections stay byte-identical to plain Postgres.
"""

import asyncio
from contextlib import asynccontextmanager
from unittest.mock import AsyncMock, patch

from datalic_postgresql import (
    CAPABILITIES,
    SUPABASE_CAPABILITIES,
    PostgreSQLConnector,
    SupabaseConnector,
)


def _run(coro):
    return asyncio.new_event_loop().run_until_complete(coro)


class TestFlavor:
    def test_database_type(self):
        conn = SupabaseConnector({"database": "test"})
        assert conn.database_type == "supabase"

    def test_is_postgres_subclass(self):
        assert issubclass(SupabaseConnector, PostgreSQLConnector)

    def test_capabilities_match_plain_postgres(self):
        assert SUPABASE_CAPABILITIES is CAPABILITIES


class TestPoolerDetection:
    def test_pooler_port_detected(self):
        conn = SupabaseConnector({"host": "x", "port": 6543})
        assert conn._is_pooler_endpoint() is True

    def test_pooler_hostname_detected(self):
        conn = SupabaseConnector(
            {"host": "aws-0-eu-central-1.pooler.supabase.com", "port": 5432}
        )
        assert conn._is_pooler_endpoint() is True

    def test_direct_url_not_pooler(self):
        conn = SupabaseConnector({"host": "db.abcdefgh.supabase.co", "port": 5432})
        assert conn._is_pooler_endpoint() is False

    def test_explicit_override_wins_both_ways(self):
        forced_on = SupabaseConnector({"host": "x", "port": 5432, "pooler": True})
        forced_off = SupabaseConnector({"host": "x", "port": 6543, "pooler": False})
        assert forced_on._is_pooler_endpoint() is True
        assert forced_off._is_pooler_endpoint() is False


class _StubPool:
    """Pool double: no extensions installed, close() tracked."""

    @asynccontextmanager
    async def acquire(self):
        conn = AsyncMock()
        conn.fetchrow.return_value = None
        yield conn

    async def close(self):
        pass


class TestStatementCachePreset:
    def _connect_kwargs(self, config: dict) -> dict:
        connector = SupabaseConnector(config)
        create_pool = AsyncMock(return_value=_StubPool())
        with patch("datalic_postgresql.connector.asyncpg.create_pool", create_pool):
            _run(connector.connect())
        return create_pool.call_args.kwargs

    def test_pooled_url_disables_statement_cache_on_asyncpg_call(self):
        kwargs = self._connect_kwargs(
            {"host": "aws-0-eu-central-1.pooler.supabase.com", "port": 6543,
             "database": "postgres", "user": "u", "password": "p"}
        )
        assert kwargs["statement_cache_size"] == 0

    def test_direct_url_keeps_asyncpg_default_cache(self):
        kwargs = self._connect_kwargs(
            {"host": "db.abcdefgh.supabase.co", "port": 5432,
             "database": "postgres", "user": "u", "password": "p"}
        )
        assert "statement_cache_size" not in kwargs

    def test_plain_postgres_never_gets_the_preset(self):
        connector = PostgreSQLConnector({"host": "x", "port": 6543})
        assert "statement_cache_size" not in connector._pool_kwargs()
