"""Unit tests for the CockroachDB flavor (mocked asyncpg)."""

import asyncio
from contextlib import asynccontextmanager
from typing import Any


from datalic_db_core import (
    SupportsLocks,
    SupportsRunningQueries,
    SupportsSlowQueries,
    SupportsTableStats,
)
from datalic_postgresql import (
    COCKROACHDB_CAPABILITIES,
    CockroachDBConnector,
    PostgreSQLConnector,
)


def _run(coro):
    return asyncio.new_event_loop().run_until_complete(coro)


class _StubConn:
    def __init__(self, fetchval_results: list[Any] | None = None):
        self._fetchval_results = list(fetchval_results or [])
        self.executed: list[str] = []

    async def fetchval(self, query: str, *params) -> Any:
        return self._fetchval_results.pop(0)

    async def execute(self, query: str, *params) -> str:
        self.executed.append(query)
        return "CANCEL QUERIES 1"


class _StubPool:
    def __init__(self, conn: _StubConn):
        self._conn = conn

    @asynccontextmanager
    async def acquire(self):
        yield self._conn


class TestFlavor:
    def test_database_type(self):
        conn = CockroachDBConnector({"database": "test"})
        assert conn.database_type == "cockroachdb"

    def test_is_postgres_subclass(self):
        assert issubclass(CockroachDBConnector, PostgreSQLConnector)


class TestCapabilityGating:
    """Unsupported catalog features: flag off + method absent — both gates
    agree, so no caller ever runs a query CockroachDB cannot answer."""

    def test_slow_queries_capability_off(self):
        assert COCKROACHDB_CAPABILITIES.slow_queries is False

    def test_locks_capability_off(self):
        assert COCKROACHDB_CAPABILITIES.locks is False

    def test_table_stats_capability_off(self):
        assert COCKROACHDB_CAPABILITIES.table_stats is False

    def test_supported_flags_stay_on(self):
        assert COCKROACHDB_CAPABILITIES.running_queries is True
        assert COCKROACHDB_CAPABILITIES.explain is True

    def test_slow_queries_isinstance_gate_false(self):
        conn = CockroachDBConnector({"database": "test"})
        assert not isinstance(conn, SupportsSlowQueries)

    def test_locks_isinstance_gate_false(self):
        conn = CockroachDBConnector({"database": "test"})
        assert not isinstance(conn, SupportsLocks)

    def test_table_stats_isinstance_gate_false(self):
        conn = CockroachDBConnector({"database": "test"})
        assert not isinstance(conn, SupportsTableStats)
        assert conn.get_table_stats is None

    def test_supported_protocols_still_pass(self):
        conn = CockroachDBConnector({"database": "test"})
        assert isinstance(conn, SupportsRunningQueries)

    def test_get_slow_queries_marked_unimplemented(self):
        """The inherited method is overridden with None (the Protocol
        opt-out marker), so no caller can invoke the pg_stat_statements
        query CockroachDB would reject."""
        conn = CockroachDBConnector({"database": "test"})
        assert conn.get_slow_queries is None

    def test_get_locks_marked_unimplemented(self):
        conn = CockroachDBConnector({"database": "test"})
        assert conn.get_locks is None

    def test_plain_postgres_keeps_all_gated_features(self):
        conn = PostgreSQLConnector({"database": "test"})
        assert isinstance(conn, SupportsSlowQueries)
        assert isinstance(conn, SupportsLocks)
        assert isinstance(conn, SupportsTableStats)


