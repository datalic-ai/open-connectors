"""Unit tests for PostgreSQLConnector.introspect_scope (mocked asyncpg)."""

import asyncio
from contextlib import asynccontextmanager
from typing import Any

from datalic_postgresql import PostgreSQLConnector


def _run(coro):
    return asyncio.new_event_loop().run_until_complete(coro)


class _StubConn:
    def __init__(self, responses: list[list[dict[str, Any]]]):
        self._responses = list(responses)
        self.queries: list[str] = []

    async def fetch(self, query: str, *params) -> list[dict[str, Any]]:
        self.queries.append(query)
        return self._responses.pop(0) if self._responses else []


class _StubPool:
    def __init__(self, conn: _StubConn):
        self._conn = conn

    @asynccontextmanager
    async def acquire(self):
        yield self._conn


def _make_connector(responses: list[list[dict[str, Any]]]) -> PostgreSQLConnector:
    c = PostgreSQLConnector({"database": "shop"})
    c._pool = _StubPool(_StubConn(responses))
    return c


def test_introspect_scope_maps_schemas_tables_views():
    """Regression: the PostgreSQL connector shipped without introspect_scope,
    so the engine's /connections/introspect returned 501 and the connection
    wizard swallowed it, showing 'No databases discovered'. Symptom that
    motivated this test: the Security step never listed any tables for a
    Postgres connection, so the include/exclude table picker never appeared.
    """
    schemas = [{"schema_name": "public"}, {"schema_name": "analytics"}]
    tables = [
        {"table_schema": "public", "table_name": "orders", "table_type": "BASE TABLE"},
        {"table_schema": "public", "table_name": "v_recent", "table_type": "VIEW"},
        {"table_schema": "analytics", "table_name": "remote_users", "table_type": "FOREIGN"},
        {"table_schema": "public", "table_name": "scratch", "table_type": "LOCAL TEMPORARY"},
    ]
    matviews = [{"schemaname": "analytics", "matviewname": "daily_rollup"}]
    c = _make_connector([schemas, tables, matviews])

    result = _run(c.introspect_scope())

    # One database (Postgres binds one DB per connection); schema_count counts
    # the non-system schemas; table_count counts BASE TABLEs only.
    assert result["databases"] == [
        {"name": "shop", "schema_count": 2, "table_count": 1}
    ]

    by_name = {o["name"]: o for o in result["objects"]}
    # The LOCAL TEMPORARY object is dropped; everything else maps to the
    # shared IntrospectedObject taxonomy.
    assert set(by_name) == {"orders", "v_recent", "remote_users", "daily_rollup"}

    assert by_name["orders"]["object_type"] == "table"
    assert by_name["orders"]["is_writable_target"] is True
    assert by_name["orders"]["is_federation_route"] is False
    assert by_name["orders"]["database"] == "shop"
    assert by_name["orders"]["schema"] == "public"

    assert by_name["v_recent"]["object_type"] == "view"
    assert by_name["v_recent"]["is_writable_target"] is False

    # Foreign tables read through to a remote server — flagged as a route.
    assert by_name["remote_users"]["object_type"] == "foreign_table"
    assert by_name["remote_users"]["is_federation_route"] is True

    assert by_name["daily_rollup"]["object_type"] == "materialized_view"
    assert by_name["daily_rollup"]["is_writable_target"] is False


def test_introspect_scope_excludes_system_schemas():
    """System schemas must be filtered out in the SQL predicate so they never
    reach the user-facing scope picker."""
    c = _make_connector([[], [], []])
    _run(c.introspect_scope())

    schema_query = c._pool._conn.queries[0]
    assert "information_schema" in schema_query
    assert "pg_catalog" in schema_query
    assert "pg_toast" in schema_query
    assert "pg_temp_%" in schema_query
    assert "pg_toast_temp_%" in schema_query


def test_introspect_scope_empty_database():
    """A reachable database with no user objects returns a single database
    entry with zero tables — not an empty list (which the client reads as
    'introspection unsupported')."""
    c = _make_connector([[], [], []])
    result = _run(c.introspect_scope())
    assert result["databases"] == [
        {"name": "shop", "schema_count": 0, "table_count": 0}
    ]
    assert result["objects"] == []
