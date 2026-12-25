"""Unit tests for the Postgres-wire engine keys (mocked asyncpg).

YugabyteDB, Greenplum, AlloyDB and Aurora PostgreSQL are thin subclasses
of the Postgres driver. These tests pin what differs per engine: the
connector key, the version label (read from the server, never assumed),
the catalog gates, and that pgvector detection is inherited unchanged.
"""

import asyncio
import logging
from contextlib import asynccontextmanager
from typing import Any

import asyncpg
import pytest

from datalic_db_core import (
    SupportsLocks,
    SupportsRunningQueries,
    SupportsSlowQueries,
    SupportsTableStats,
    SupportsVectorSearch,
)
from datalic_postgresql import (
    ALLOYDB_CAPABILITIES,
    AURORA_POSTGRES_CAPABILITIES,
    CAPABILITIES,
    GREENPLUM_CAPABILITIES,
    YUGABYTEDB_CAPABILITIES,
    AlloyDBConnector,
    AuroraPostgresConnector,
    GreenplumConnector,
    PostgreSQLConnector,
    YugabyteDBConnector,
)
from datalic_postgresql.connector import (
    label_greenplum_version,
    label_yugabytedb_version,
)

YB_VERSION = (
    "PostgreSQL 11.2-YB-2024.2.2.1-b0 on aarch64-unknown-linux-gnu, compiled by "
    "clang version 17.0.6, 64-bit"
)
GP_VERSION = (
    "PostgreSQL 9.4.26 (Greenplum Database 6.25.3 build commit:abc) on "
    "x86_64-unknown-linux-gnu, compiled by gcc"
)
PG_VERSION = "PostgreSQL 15.5 on x86_64-pc-linux-gnu, compiled by gcc, 64-bit"

ENGINES = [
    (YugabyteDBConnector, "yugabytedb"),
    (GreenplumConnector, "greenplum"),
    (AlloyDBConnector, "alloydb"),
    (AuroraPostgresConnector, "aurora-postgres"),
]


def _run(coro):
    return asyncio.new_event_loop().run_until_complete(coro)


class _StubConn:
    """Answers fetchval by matching a substring of the query; records fetches."""

    def __init__(self, fetchval_map: dict[str, Any] | None = None,
                 fetchrow_result: Any = None, fetch_result: list | None = None):
        self._map = fetchval_map or {}
        self._fetchrow_result = fetchrow_result
        self._fetch_result = fetch_result or []
        self.fetched: list[str] = []

    async def fetchval(self, query: str, *params) -> Any:
        for needle, value in self._map.items():
            if needle in query:
                if isinstance(value, Exception):
                    raise value
                return value
        raise AssertionError(f"unexpected fetchval: {query}")

    async def fetchrow(self, query: str, *params) -> Any:
        self.fetched.append(query)
        return self._fetchrow_result

    async def fetch(self, query: str, *params) -> list:
        self.fetched.append(query)
        return self._fetch_result


class _StubPool:
    def __init__(self, conn: _StubConn):
        self._conn = conn

    @asynccontextmanager
    async def acquire(self):
        yield self._conn


def _with(cls, conn: _StubConn):
    connector = cls({"database": "test"})
    connector._pool = _StubPool(conn)
    return connector


@pytest.mark.parametrize("cls,key", ENGINES)
def test_database_type_is_engine_key(cls, key):
    assert cls({"database": "t"}).database_type == key
    assert issubclass(cls, PostgreSQLConnector)


class TestVersionLabels:
    def test_yugabyte_label_from_ysql_version(self):
        assert label_yugabytedb_version(YB_VERSION) == "YugabyteDB 2024.2.2.1 (PostgreSQL 11.2)"

    def test_yugabyte_label_none_on_plain_postgres(self):
        assert label_yugabytedb_version(PG_VERSION) is None

    def test_greenplum_label(self):
        assert label_greenplum_version(GP_VERSION) == "Greenplum 6.25.3 (PostgreSQL 9.4.26)"

    def test_greenplum_label_none_on_plain_postgres(self):
        assert label_greenplum_version(PG_VERSION) is None

    def test_yugabyte_get_version(self):
        conn = _with(YugabyteDBConnector, _StubConn({"version()": YB_VERSION}))
        assert _run(conn.get_version()) == "YugabyteDB 2024.2.2.1 (PostgreSQL 11.2)"

    def test_greenplum_get_version(self):
        conn = _with(GreenplumConnector, _StubConn({"version()": GP_VERSION}))
        assert _run(conn.get_version()) == "Greenplum 6.25.3 (PostgreSQL 9.4.26)"

    @pytest.mark.parametrize("cls", [YugabyteDBConnector, GreenplumConnector])
    def test_unrecognised_server_returns_raw_and_warns(self, cls, caplog):
        """A flavor key pointed at another server must not mislabel it."""
        conn = _with(cls, _StubConn({"version()": PG_VERSION}))
        with caplog.at_level(logging.WARNING):
            assert _run(conn.get_version()) == PG_VERSION
        assert "did not identify" in caplog.text

    def test_alloydb_label_when_alloydb_settings_present(self):
        conn = _with(AlloyDBConnector, _StubConn({"version()": PG_VERSION, "pg_settings": 1}))
        assert _run(conn.get_version()) == "AlloyDB (PostgreSQL 15.5)"

    def test_alloydb_raw_when_settings_absent(self, caplog):
        conn = _with(AlloyDBConnector, _StubConn({"version()": PG_VERSION, "pg_settings": None}))
        with caplog.at_level(logging.WARNING):
            assert _run(conn.get_version()) == PG_VERSION
        assert "did not identify as AlloyDB" in caplog.text

    def test_aurora_label(self):
        conn = _with(AuroraPostgresConnector, _StubConn(
            {"aurora_version": "15.4.3", "version()": PG_VERSION}))
        assert _run(conn.get_version()) == "Aurora PostgreSQL 15.4.3 (PostgreSQL 15.5)"

    def test_aurora_raw_when_function_missing(self, caplog):
        conn = _with(AuroraPostgresConnector, _StubConn({
            "aurora_version": asyncpg.exceptions.UndefinedFunctionError("no aurora_version"),
            "version()": PG_VERSION,
        }))
        with caplog.at_level(logging.WARNING):
            assert _run(conn.get_version()) == PG_VERSION
        assert "not Aurora" in caplog.text


class TestYugabyteDB:
    def test_default_port_is_ysql(self):
        dsn = YugabyteDBConnector({"host": "h", "database": "yugabyte"})._pool_kwargs()["dsn"]
        assert "@h:5433/" in dsn

    def test_explicit_port_wins(self):
        dsn = YugabyteDBConnector({"host": "h", "port": 6000})._pool_kwargs()["dsn"]
        assert "@h:6000/" in dsn

    def test_caller_config_not_mutated(self):
        cfg = {"host": "h"}
        YugabyteDBConnector(cfg)
        assert cfg == {"host": "h"}

    def test_capabilities_match_plain_postgres(self):
        assert YUGABYTEDB_CAPABILITIES is CAPABILITIES

    def test_table_stats_report_no_sizes(self):
        """DocDB storage is not measured by pg relation-size functions; the
        stats must not carry those numbers."""
        row = {"row_count": 5, "n_dead_tup": 0, "last_vacuum": None,
               "last_autovacuum": None, "last_analyze": None, "last_autoanalyze": None}
        stub = _StubConn(fetchrow_result=row)
        stats = _run(_with(YugabyteDBConnector, stub).get_table_stats("t"))
        assert stats.row_count == 5
        assert stats.total_size_bytes is None
        assert "pg_total_relation_size" not in stub.fetched[0]


class TestGreenplum:
    def test_slow_queries_gated(self):
        assert GREENPLUM_CAPABILITIES.slow_queries is False
        conn = GreenplumConnector({"database": "t"})
        assert conn.get_slow_queries is None
        assert not isinstance(conn, SupportsSlowQueries)

    def test_other_monitoring_still_supported(self):
        conn = GreenplumConnector({"database": "t"})
        assert isinstance(conn, SupportsRunningQueries)
        assert isinstance(conn, SupportsLocks)
        assert isinstance(conn, SupportsTableStats)

    def test_running_queries_avoid_96_wait_columns(self):
        """Greenplum 6 (Postgres 9.4) has no wait_event columns."""
        stub = _StubConn(fetch_result=[{
            "pid": "7", "query": "SELECT 1", "state": "active", "duration_ms": 3.0,
            "usename": "gpadmin", "datname": "db"}])
        rows = _run(_with(GreenplumConnector, stub).get_running_queries())
        assert rows[0].pid == "7" and rows[0].user == "gpadmin"
        assert "wait_event" not in stub.fetched[0]

    def test_locks_avoid_96_wait_columns(self):
        stub = _StubConn(fetch_result=[{
            "pid": "7", "lock_type": "relation", "mode": "AccessShareLock",
            "granted": True, "relation": "t", "database": "db", "query": "q"}])
        locks = _run(_with(GreenplumConnector, stub).get_locks())
        assert locks[0].mode == "AccessShareLock"
        assert "wait_event" not in stub.fetched[0]

    def test_gp_catalog_schemas_hidden_from_scope(self):
        assert "gp_toolkit" in GreenplumConnector._SCOPE_SYSTEM_SCHEMAS
        assert "gp_toolkit" not in PostgreSQLConnector._SCOPE_SYSTEM_SCHEMAS

    def test_distribution_key_hash(self):
        class _Conn(_StubConn):
            async def fetchrow(self, q, *p):
                return {"localoid": 42, "distkey": [2, 1], "policytype": "p"}

            async def fetch(self, q, *p):
                return [{"attnum": 1, "attname": "a"}, {"attnum": 2, "attname": "b"}]

        result = _run(_with(GreenplumConnector, _Conn()).get_distribution_key("t"))
        assert result == {"policy": "hash", "columns": ["b", "a"]}

    def test_distribution_key_random_on_gp6(self):
        class _Conn(_StubConn):
            async def fetchrow(self, q, *p):
                return {"localoid": 42, "attrnums": None}

        result = _run(_with(GreenplumConnector, _Conn()).get_distribution_key("t"))
        assert result == {"policy": "random", "columns": []}

    def test_distribution_key_replicated(self):
        class _Conn(_StubConn):
            async def fetchrow(self, q, *p):
                return {"localoid": 42, "distkey": [], "policytype": "r"}

        result = _run(_with(GreenplumConnector, _Conn()).get_distribution_key("t"))
        assert result["policy"] == "replicated"

    def test_distribution_key_none_for_unknown_relation(self):
        result = _run(_with(GreenplumConnector, _StubConn()).get_distribution_key("v"))
        assert result == {"policy": "none", "columns": []}

    def test_distribution_key_validates_identifier(self):
        with pytest.raises(ValueError):
            _run(_with(GreenplumConnector, _StubConn()).get_distribution_key("t; DROP"))


def test_alloydb_and_aurora_share_postgres_capabilities():
    assert ALLOYDB_CAPABILITIES is CAPABILITIES
    assert AURORA_POSTGRES_CAPABILITIES is CAPABILITIES


@pytest.mark.parametrize("cls,key", ENGINES)
def test_pgvector_detection_is_inherited(cls, key):
    """Every engine runs the family's pgvector probe on connect: the vector
    search capability appears only when the extension is detected."""

    class _Conn:
        def __init__(self, row):
            self._row = row

        async def fetchrow(self, query, *params):
            assert "extname = 'vector'" in query
            return self._row

    for row, expected in (({"extversion": "0.8.0", "nspname": "public"}, True), (None, False)):
        connector = cls({"database": "t"})
        connector._pool = _StubPool(_Conn(row))
        _run(connector._on_connected())
        assert connector.has_pgvector is expected
        assert isinstance(connector, SupportsVectorSearch) is expected
