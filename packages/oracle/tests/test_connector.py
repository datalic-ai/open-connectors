"""Unit tests for Oracle connector (no database connection required)."""

import asyncio
from contextlib import asynccontextmanager


from datalic_db_core import (
    DatabaseConnector,
    SupportsExplain,
    SupportsIndexes,
    SupportsTableStats,
    SupportsDDL,
    SupportsSample,
)
from datalic_oracle import OracleConnector, CAPABILITIES


def _run(coro):
    return asyncio.new_event_loop().run_until_complete(coro)


class TestCapabilities:
    def test_explain_enabled(self):
        assert CAPABILITIES.explain is True

    def test_indexes_enabled(self):
        assert CAPABILITIES.indexes is True

    def test_table_stats_enabled(self):
        assert CAPABILITIES.table_stats is True

    def test_ddl_enabled(self):
        assert CAPABILITIES.ddl is True

    def test_database_stats_enabled(self):
        assert CAPABILITIES.database_stats is True

    def test_sample_enabled(self):
        assert CAPABILITIES.sample is True

    def test_validate_query_enabled(self):
        assert CAPABILITIES.validate_query is True

    def test_it_does_not_write(self):
        assert CAPABILITIES.write is False


class TestProtocolCompliance:
    def test_is_database_connector(self):
        conn = OracleConnector({"username": "testuser"})
        assert isinstance(conn, DatabaseConnector)

    def test_supports_explain(self):
        conn = OracleConnector({"username": "testuser"})
        assert isinstance(conn, SupportsExplain)

    def test_supports_indexes(self):
        conn = OracleConnector({"username": "testuser"})
        assert isinstance(conn, SupportsIndexes)

    def test_supports_table_stats(self):
        conn = OracleConnector({"username": "testuser"})
        assert isinstance(conn, SupportsTableStats)

    def test_supports_ddl(self):
        conn = OracleConnector({"username": "testuser"})
        assert isinstance(conn, SupportsDDL)

    def test_supports_sample(self):
        conn = OracleConnector({"username": "testuser"})
        assert isinstance(conn, SupportsSample)


class TestInit:
    def test_schema_from_username_uppercased(self):
        conn = OracleConnector({"username": "scott"})
        assert conn._schema == "SCOTT"

    def test_schema_from_user_uppercased(self):
        conn = OracleConnector({"user": "admin"})
        assert conn._schema == "ADMIN"

    def test_schema_default_empty(self):
        conn = OracleConnector({})
        assert conn._schema == ""

    def test_config_preserved(self):
        cfg = {"username": "scott", "host": "orahost", "port": 1521}
        conn = OracleConnector(cfg)
        assert conn.config is cfg

    def test_database_type(self):
        conn = OracleConnector({"username": "scott"})
        assert conn.database_type == "oracle"

    def test_pool_initially_none(self):
        conn = OracleConnector({"username": "scott"})
        assert conn._pool is None


class TestEntryPoint:
    def test_connector_registered(self):
        """Verify entry_points registration works."""
        from datalic_db_core import ConnectorRegistry
        ConnectorRegistry.reset()
        ConnectorRegistry.register("oracle", OracleConnector)
        assert ConnectorRegistry.is_available("oracle")
        cls = ConnectorRegistry.get("oracle")
        assert cls is OracleConnector

    def test_create_from_registry(self):
        from datalic_db_core import ConnectorRegistry
        ConnectorRegistry.reset()
        ConnectorRegistry.register("oracle", OracleConnector)
        instance = ConnectorRegistry.create("oracle", {"username": "scott", "host": "localhost"})
        assert isinstance(instance, OracleConnector)
        assert instance.config["username"] == "scott"


# ---------------------------------------------------------------------
# list_tables — schema-qualified canonical form
#
# Mirrors the merged datalic-duckdb behaviour: ``list_tables`` returns
# ``[{"name", "schema", "fully_qualified"}]`` so the agent can paste
# the qualified identifier straight into an ``exec_oracle`` call.
# ---------------------------------------------------------------------


class _ListTablesCursor:
    """Sync cursor stub that records the query/binds and returns rows."""

    def __init__(self, rows):
        self._rows = rows
        self.queries: list[tuple[str, list | None]] = []

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        return False

    def execute(self, query, params=None):
        self.queries.append((query, params))

    def fetchall(self):
        return list(self._rows)


class _ListTablesConn:
    def __init__(self, cursor: _ListTablesCursor):
        self._cursor = cursor

    def cursor(self):
        return self._cursor


class _ListTablesPool:
    def __init__(self, conn: _ListTablesConn):
        self._conn = conn

    @asynccontextmanager
    async def acquire(self):
        yield self._conn


def _make_connector_with_rows(rows, *, username: str = "scott") -> OracleConnector:
    c = OracleConnector({"username": username})
    c._pool = _ListTablesPool(_ListTablesConn(_ListTablesCursor(rows)))
    return c


class TestListTablesQualifiedShape:
    def test_list_tables_returns_qualified_dict_shape(self):
        """list_tables yields {name, schema, fully_qualified} per row.

        Mirrors the merged datalic-duckdb change so the agent gets a
        canonical, dialect-quoted identifier without a second round-trip.
        """
        c = _make_connector_with_rows([("SALES",), ("CUSTOMERS",)])
        items = _run(c.list_tables())
        assert items == [
            {
                "name": "SALES",
                "schema": "SCOTT",
                "fully_qualified": '"SCOTT"."SALES"',
            },
            {
                "name": "CUSTOMERS",
                "schema": "SCOTT",
                "fully_qualified": '"SCOTT"."CUSTOMERS"',
            },
        ]

    def test_list_tables_uses_username_uppercased_as_default_schema(self):
        """Oracle uppercases unquoted identifiers; the default schema
        derived from ``username`` follows the same rule."""
        c = _make_connector_with_rows([("T",)], username="scott")
        items = _run(c.list_tables())
        assert items[0]["schema"] == "SCOTT"
        assert items[0]["fully_qualified"] == '"SCOTT"."T"'

    def test_list_tables_honours_explicit_schema_arg_uppercased(self):
        """When the caller supplies a schema, it's uppercased before use
        and replaces the connector default."""
        c = _make_connector_with_rows([("X",)], username="scott")
        items = _run(c.list_tables(schema="hr"))
        assert items == [
            {
                "name": "X",
                "schema": "HR",
                "fully_qualified": '"HR"."X"',
            }
        ]

    def test_list_tables_quoting_is_ansi_double_quote(self):
        """Quoting rule: ANSI double-quote on both schema and table.
        Oracle accepts this in every SELECT / JOIN / DDL clause."""
        c = _make_connector_with_rows([("ORDERS",)])
        fq = _run(c.list_tables())[0]["fully_qualified"]
        assert fq.startswith('"') and fq.endswith('"')
        assert fq.count('"') == 4
        assert '.' in fq

    def test_list_tables_empty(self):
        c = _make_connector_with_rows([])
        assert _run(c.list_tables()) == []
