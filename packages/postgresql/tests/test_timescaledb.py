"""Unit tests for the TimescaleDB flavor (mocked asyncpg)."""

import asyncio
from contextlib import asynccontextmanager
from typing import Any
from unittest.mock import AsyncMock, patch

import pytest

from datalic_db_core import SchemaResponse
from datalic_postgresql import (
    CAPABILITIES,
    TIMESCALEDB_CAPABILITIES,
    PostgreSQLConnector,
    TimescaleDBConnector,
)


def _run(coro):
    return asyncio.new_event_loop().run_until_complete(coro)


class _StubConn:
    def __init__(self, fetchval_results: list[Any]):
        self._fetchval_results = list(fetchval_results)
        self.queries: list[str] = []

    async def fetchval(self, query: str, *params) -> Any:
        self.queries.append(query)
        return self._fetchval_results.pop(0)

    async def fetchrow(self, query: str, *params) -> Any:
        # The base connector's pgvector detection probes with fetchrow;
        # this stub server has no extensions.
        self.queries.append(query)
        return None


class _StubPool:
    def __init__(self, conn: _StubConn):
        self._conn = conn
        self.closed = False

    @asynccontextmanager
    async def acquire(self):
        yield self._conn

    async def close(self):
        self.closed = True


class TestFlavor:
    def test_database_type(self):
        conn = TimescaleDBConnector({"database": "test"})
        assert conn.database_type == "timescaledb"

    def test_is_postgres_subclass(self):
        assert issubclass(TimescaleDBConnector, PostgreSQLConnector)

    def test_capabilities_match_plain_postgres(self):
        # Same server catalog as Postgres — the flavor shares the flags.
        assert TIMESCALEDB_CAPABILITIES is CAPABILITIES


class TestExtensionCheck:
    def test_connect_fails_without_extension(self):
        """Missing timescaledb extension = clear connect error, and the
        half-open pool is torn down — never a silent plain-Postgres session."""
        connector = TimescaleDBConnector({"database": "test"})
        pool = _StubPool(_StubConn([None]))  # extversion lookup finds nothing

        async def fake_create_pool(**kwargs):
            return pool

        with patch(
            "datalic_postgresql.connector.asyncpg.create_pool",
            side_effect=fake_create_pool,
        ):
            with pytest.raises(ConnectionError, match="timescaledb extension"):
                _run(connector.connect())

        assert pool.closed is True
        assert connector._pool is None

    def test_connect_stores_extension_version(self):
        connector = TimescaleDBConnector({"database": "test"})
        pool = _StubPool(_StubConn(["2.14.2"]))

        async def fake_create_pool(**kwargs):
            return pool

        with patch(
            "datalic_postgresql.connector.asyncpg.create_pool",
            side_effect=fake_create_pool,
        ):
            _run(connector.connect())

        assert connector._timescaledb_version == "2.14.2"
        assert connector._pool is pool


class TestHypertableMarking:
    def _describe(self, hypertable_lookup: Any) -> SchemaResponse:
        connector = TimescaleDBConnector({"database": "test"})
        connector._pool = _StubPool(_StubConn([hypertable_lookup]))
        base_response = SchemaResponse(name="metrics", database_type="timescaledb")
        with patch.object(
            PostgreSQLConnector, "describe_table",
            AsyncMock(return_value=base_response),
        ):
            return _run(connector.describe_table("metrics"))

    def test_hypertable_is_marked(self):
        response = self._describe(hypertable_lookup=1)
        assert response.table_type == "HYPERTABLE"

    def test_plain_table_keeps_default_type(self):
        response = self._describe(hypertable_lookup=None)
        assert response.table_type == "TABLE"
