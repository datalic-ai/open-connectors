"""Unit tests for PostgreSQL connector (mocked asyncpg)."""

import asyncio
from contextlib import asynccontextmanager
from typing import Any


from datalic_db_core import (
    DatabaseConnector,
    SupportsExplain,
    SupportsIndexes,
    SupportsSlowQueries,
    SupportsRunningQueries,
    SupportsTableStats,
    SupportsDDL,
    SupportsSample,
)
from datalic_postgresql import PostgreSQLConnector, CAPABILITIES


def _run(coro):
    return asyncio.new_event_loop().run_until_complete(coro)


class _StubConn:
    def __init__(self, responses: list[list[dict[str, Any]]]):
        self._responses = list(responses)
        self.queries: list[str] = []

    async def fetch(self, query: str, *params) -> list[dict[str, Any]]:
        self.queries.append(query)
        if not self._responses:
            return []
        return self._responses.pop(0)


class _StubPool:
    def __init__(self, conn: _StubConn):
        self._conn = conn

    @asynccontextmanager
    async def acquire(self):
        yield self._conn


def _make_connector(
    responses: list[list[dict[str, Any]]], schema: str = "public",
) -> PostgreSQLConnector:
    c = PostgreSQLConnector({"database": "test", "schema": schema})
    c._pool = _StubPool(_StubConn(responses))
    return c


class TestCapabilities:
    def test_all_features_declared(self):
        assert CAPABILITIES.explain is True
        assert CAPABILITIES.explain_analyze is True
        assert CAPABILITIES.indexes is True
        assert CAPABILITIES.table_stats is True
        assert CAPABILITIES.ddl is True
        assert CAPABILITIES.slow_queries is True
        assert CAPABILITIES.running_queries is True
        assert CAPABILITIES.sample is True
        # PostgreSQL now exposes editable-grid row writes (SupportsRowWrite).
        assert CAPABILITIES.write is True


class TestProtocolCompliance:
    def test_is_database_connector(self):
        conn = PostgreSQLConnector({"database": "test"})
        assert isinstance(conn, DatabaseConnector)

    def test_supports_explain(self):
        conn = PostgreSQLConnector({"database": "test"})
        assert isinstance(conn, SupportsExplain)

    def test_supports_indexes(self):
        conn = PostgreSQLConnector({"database": "test"})
        assert isinstance(conn, SupportsIndexes)

    def test_supports_table_stats(self):
        conn = PostgreSQLConnector({"database": "test"})
        assert isinstance(conn, SupportsTableStats)

    def test_supports_ddl(self):
        conn = PostgreSQLConnector({"database": "test"})
        assert isinstance(conn, SupportsDDL)

    def test_supports_slow_queries(self):
        conn = PostgreSQLConnector({"database": "test"})
        assert isinstance(conn, SupportsSlowQueries)

    def test_supports_running_queries(self):
        conn = PostgreSQLConnector({"database": "test"})
        assert isinstance(conn, SupportsRunningQueries)

    def test_supports_sample(self):
        conn = PostgreSQLConnector({"database": "test"})
        assert isinstance(conn, SupportsSample)


class TestInit:
    def test_default_schema(self):
        conn = PostgreSQLConnector({"database": "test"})
        assert conn._schema == "public"

    def test_custom_schema(self):
        conn = PostgreSQLConnector({"database": "test", "schema": "myschema"})
        assert conn._schema == "myschema"

    def test_database_type(self):
        conn = PostgreSQLConnector({"database": "test"})
        assert conn.database_type == "postgresql"


class TestEntryPoint:
    def test_connector_registered(self):
        """Verify entry_points registration works."""
        from datalic_db_core import ConnectorRegistry
        ConnectorRegistry.reset()
        ConnectorRegistry.register("postgresql", PostgreSQLConnector)
        assert ConnectorRegistry.is_available("postgresql")
        cls = ConnectorRegistry.get("postgresql")
        assert cls is PostgreSQLConnector

    def test_create_from_registry(self):
        from datalic_db_core import ConnectorRegistry
        ConnectorRegistry.reset()
        ConnectorRegistry.register("postgresql", PostgreSQLConnector)
        instance = ConnectorRegistry.create("postgresql", {"database": "mydb", "host": "localhost"})
        assert isinstance(instance, PostgreSQLConnector)
        assert instance.config["database"] == "mydb"


class TestListTables:
    def test_returns_qualified_dicts_on_default_schema(self):
        c = _make_connector([
            [{"table_name": "orders"}, {"table_name": "customers"}],
        ])
        result = _run(c.list_tables())
        assert result == [
            {
                "name": "orders",
                "schema": "public",
                "fully_qualified": '"public"."orders"',
            },
            {
                "name": "customers",
                "schema": "public",
                "fully_qualified": '"public"."customers"',
            },
        ]

    def test_returns_qualified_dicts_on_non_default_schema(self):
        c = _make_connector(
            [[{"table_name": "uploads_123"}]],
            schema="user_data",
        )
        result = _run(c.list_tables())
        assert result == [
            {
                "name": "uploads_123",
                "schema": "user_data",
                "fully_qualified": '"user_data"."uploads_123"',
            },
        ]

    def test_schema_argument_overrides_default(self):
        c = _make_connector([[{"table_name": "t"}]], schema="public")
        result = _run(c.list_tables(schema="staging"))
        assert result == [
            {
                "name": "t",
                "schema": "staging",
                "fully_qualified": '"staging"."t"',
            },
        ]

    def test_empty(self):
        c = _make_connector([[]])
        assert _run(c.list_tables()) == []


class TestParseIndexColumns:
    def test_simple(self):
        from datalic_postgresql.connector import _parse_index_columns
        assert _parse_index_columns('CREATE INDEX idx ON t (col1, col2)') == ["col1", "col2"]

    def test_quoted(self):
        from datalic_postgresql.connector import _parse_index_columns
        assert _parse_index_columns('CREATE INDEX idx ON t ("Col1")') == ["Col1"]

    def test_no_match(self):
        from datalic_postgresql.connector import _parse_index_columns
        assert _parse_index_columns('invalid') == []

    def test_single_column(self):
        from datalic_postgresql.connector import _parse_index_columns
        assert _parse_index_columns('CREATE UNIQUE INDEX idx ON t (email)') == ["email"]
