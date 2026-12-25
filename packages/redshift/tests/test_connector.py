"""Unit tests for Redshift connector (no database connection required)."""

import asyncio
from contextlib import asynccontextmanager


from datalic_db_core import (
    DatabaseConnector,
    SupportsExplain,
    SupportsIndexes,
    SupportsTableStats,
    SupportsDDL,
    SupportsSlowQueries,
    SupportsRunningQueries,
    SupportsSample,
)
from datalic_redshift import RedshiftConnector, CAPABILITIES


def _run(coro):
    return asyncio.run(coro)


class _StubConn:
    def __init__(self, names: list[str]):
        self._names = names
        self.fetch_calls: list[tuple] = []

    async def fetch(self, sql, *params):
        self.fetch_calls.append((sql, params))
        # Mimic asyncpg Record tuple-indexing.
        return [(n,) for n in self._names]


class _StubPool:
    def __init__(self, conn):
        self._conn = conn

    @asynccontextmanager
    async def acquire(self):
        yield self._conn


class TestCapabilities:
    def test_explain_enabled(self):
        assert CAPABILITIES.explain is True

    def test_table_stats_enabled(self):
        assert CAPABILITIES.table_stats is True

    def test_database_stats_enabled(self):
        assert CAPABILITIES.database_stats is True

    def test_sample_enabled(self):
        assert CAPABILITIES.sample is True

    def test_indexes_disabled(self):
        assert CAPABILITIES.indexes is False

    def test_ddl_disabled(self):
        assert CAPABILITIES.ddl is False

    def test_slow_queries_disabled(self):
        assert CAPABILITIES.slow_queries is False

    def test_running_queries_disabled(self):
        assert CAPABILITIES.running_queries is False

    def test_it_does_not_write(self):
        # Editable-grid row writes (SupportsRowWrite) are implemented for
        # Redshift, so the connector advertises the write capability.
        assert CAPABILITIES.write is False


class TestProtocolCompliance:
    def test_is_database_connector(self):
        conn = RedshiftConnector({"database": "dev"})
        assert isinstance(conn, DatabaseConnector)

    def test_supports_explain(self):
        conn = RedshiftConnector({"database": "dev"})
        assert isinstance(conn, SupportsExplain)

    def test_supports_table_stats(self):
        conn = RedshiftConnector({"database": "dev"})
        assert isinstance(conn, SupportsTableStats)

    def test_supports_sample(self):
        conn = RedshiftConnector({"database": "dev"})
        assert isinstance(conn, SupportsSample)

    def test_not_supports_indexes(self):
        conn = RedshiftConnector({"database": "dev"})
        assert not isinstance(conn, SupportsIndexes)

    def test_not_supports_ddl(self):
        conn = RedshiftConnector({"database": "dev"})
        assert not isinstance(conn, SupportsDDL)

    def test_not_supports_slow_queries(self):
        conn = RedshiftConnector({"database": "dev"})
        assert not isinstance(conn, SupportsSlowQueries)

    def test_not_supports_running_queries(self):
        conn = RedshiftConnector({"database": "dev"})
        assert not isinstance(conn, SupportsRunningQueries)


class TestInit:
    def test_schema_defaults_to_public(self):
        conn = RedshiftConnector({"database": "dev"})
        assert conn._schema == "public"

    def test_schema_from_config(self):
        conn = RedshiftConnector({"database": "dev", "schema": "analytics"})
        assert conn._schema == "analytics"

    def test_default_timeout(self):
        assert RedshiftConnector.DEFAULT_TIMEOUT == 300.0

    def test_config_preserved(self):
        cfg = {"database": "dev", "host": "cluster.redshift.amazonaws.com", "port": 5439}
        conn = RedshiftConnector(cfg)
        assert conn.config is cfg

    def test_database_type(self):
        conn = RedshiftConnector({"database": "dev"})
        assert conn.database_type == "redshift"

    def test_pool_initially_none(self):
        conn = RedshiftConnector({"database": "dev"})
        assert conn._pool is None


class TestEntryPoint:
    def test_connector_registered(self):
        """Verify entry_points registration works."""
        from datalic_db_core import ConnectorRegistry
        ConnectorRegistry.reset()
        ConnectorRegistry.register("redshift", RedshiftConnector)
        assert ConnectorRegistry.is_available("redshift")
        cls = ConnectorRegistry.get("redshift")
        assert cls is RedshiftConnector

    def test_create_from_registry(self):
        from datalic_db_core import ConnectorRegistry
        ConnectorRegistry.reset()
        ConnectorRegistry.register("redshift", RedshiftConnector)
        instance = ConnectorRegistry.create("redshift", {"database": "dev", "host": "localhost"})
        assert isinstance(instance, RedshiftConnector)
        assert instance.config["database"] == "dev"


class TestListTables:
    """Pins the schema-qualified shape returned by ``list_tables``.

    Mirrors the merged datalic-duckdb contract: every per-DB driver
    that opts in returns ``[{name, schema, fully_qualified}]`` so the
    agent pastes the qualified form straight into ``exec_<dialect>``
    instead of guessing at quoting or schema prefixes.
    """

    def test_list_tables_returns_schema_quoted_name_ready_for_execute(self):
        """Symptom this pins: the agent issued ``exec_redshift`` with
        ``FROM orders`` against a connection whose tables live in
        schema ``analytics``. Redshift errored on the unqualified
        name. ``list_tables`` now returns the dialect-quoted
        ``"analytics"."orders"`` so the canonical form is in the
        tool result directly."""
        conn = RedshiftConnector({"database": "dev", "schema": "analytics"})
        conn._pool = _StubPool(_StubConn(["orders", "users"]))
        items = _run(conn.list_tables())
        assert items == [
            {
                "name": "orders",
                "schema": "analytics",
                "fully_qualified": '"analytics"."orders"',
            },
            {
                "name": "users",
                "schema": "analytics",
                "fully_qualified": '"analytics"."users"',
            },
        ]

    def test_list_tables_honours_explicit_schema_arg(self):
        """Explicit ``schema=`` overrides the connector default and
        is the value that appears in the qualified string."""
        conn = RedshiftConnector({"database": "dev", "schema": "public"})
        stub = _StubConn(["sales"])
        conn._pool = _StubPool(stub)
        items = _run(conn.list_tables(schema="reporting"))
        assert items == [
            {
                "name": "sales",
                "schema": "reporting",
                "fully_qualified": '"reporting"."sales"',
            }
        ]
        # The override is what the query was parameterised by.
        assert stub.fetch_calls[0][1] == ("reporting",)

    def test_list_tables_empty_schema_returns_empty_list(self):
        conn = RedshiftConnector({"database": "dev"})
        conn._pool = _StubPool(_StubConn([]))
        assert _run(conn.list_tables()) == []
