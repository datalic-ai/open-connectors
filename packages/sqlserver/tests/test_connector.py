"""Unit tests for SQL Server connector (no database connection required)."""

import asyncio
from unittest.mock import AsyncMock, MagicMock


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
from datalic_sqlserver import SQLServerConnector, CAPABILITIES


class TestCapabilities:
    def test_explain_enabled(self):
        assert CAPABILITIES.explain is True

    def test_indexes_enabled(self):
        assert CAPABILITIES.indexes is True

    def test_table_stats_enabled(self):
        assert CAPABILITIES.table_stats is True

    def test_database_stats_enabled(self):
        assert CAPABILITIES.database_stats is True

    def test_ddl_enabled(self):
        assert CAPABILITIES.ddl is True

    def test_slow_queries_enabled(self):
        assert CAPABILITIES.slow_queries is True

    def test_running_queries_enabled(self):
        assert CAPABILITIES.running_queries is True

    def test_sample_enabled(self):
        assert CAPABILITIES.sample is True

    def test_it_does_not_write(self):
        assert CAPABILITIES.write is False


class TestProtocolCompliance:
    def test_is_database_connector(self):
        conn = SQLServerConnector({"database": "test"})
        assert isinstance(conn, DatabaseConnector)

    def test_supports_explain(self):
        conn = SQLServerConnector({"database": "test"})
        assert isinstance(conn, SupportsExplain)

    def test_supports_indexes(self):
        conn = SQLServerConnector({"database": "test"})
        assert isinstance(conn, SupportsIndexes)

    def test_supports_table_stats(self):
        conn = SQLServerConnector({"database": "test"})
        assert isinstance(conn, SupportsTableStats)

    def test_supports_ddl(self):
        conn = SQLServerConnector({"database": "test"})
        assert isinstance(conn, SupportsDDL)

    def test_supports_slow_queries(self):
        conn = SQLServerConnector({"database": "test"})
        assert isinstance(conn, SupportsSlowQueries)

    def test_supports_running_queries(self):
        conn = SQLServerConnector({"database": "test"})
        assert isinstance(conn, SupportsRunningQueries)

    def test_supports_sample(self):
        conn = SQLServerConnector({"database": "test"})
        assert isinstance(conn, SupportsSample)


class TestInit:
    def test_default_schema(self):
        conn = SQLServerConnector({"database": "test"})
        assert conn._schema == "dbo"

    def test_custom_schema(self):
        conn = SQLServerConnector({"database": "test", "schema": "myschema"})
        assert conn._schema == "myschema"

    def test_database_type(self):
        conn = SQLServerConnector({"database": "test"})
        assert conn.database_type == "sqlserver"

    def test_config_preserved(self):
        cfg = {"database": "mydb", "host": "remotehost", "port": 1433}
        conn = SQLServerConnector(cfg)
        assert conn.config is cfg

    def test_pool_initially_none(self):
        conn = SQLServerConnector({"database": "test"})
        assert conn._pool is None

    def test_database_stored(self):
        conn = SQLServerConnector({"database": "mydb"})
        assert conn._database == "mydb"


class TestConnectionString:
    def test_default_connection_string(self):
        conn = SQLServerConnector({
            "host": "myserver", "port": 1433, "database": "mydb",
            "user": "sa", "password": "pass123",
        })
        cs = conn._build_connection_string()
        assert "DRIVER={ODBC Driver 18 for SQL Server}" in cs
        assert "SERVER=myserver,1433" in cs
        assert "DATABASE=mydb" in cs
        assert "UID=sa" in cs
        assert "PWD=pass123" in cs

    def test_custom_driver(self):
        conn = SQLServerConnector({
            "host": "h", "database": "d", "user": "u", "password": "p",
            "driver": "ODBC Driver 17 for SQL Server",
        })
        cs = conn._build_connection_string()
        assert "DRIVER={ODBC Driver 17 for SQL Server}" in cs

    def test_default_port(self):
        conn = SQLServerConnector({"database": "d", "user": "u", "password": "p"})
        cs = conn._build_connection_string()
        assert "SERVER=localhost,1433" in cs


class TestEntryPoint:
    def test_connector_registered(self):
        from datalic_db_core import ConnectorRegistry
        ConnectorRegistry.reset()
        ConnectorRegistry.register("sqlserver", SQLServerConnector)
        assert ConnectorRegistry.is_available("sqlserver")
        cls = ConnectorRegistry.get("sqlserver")
        assert cls is SQLServerConnector

    def test_create_from_registry(self):
        from datalic_db_core import ConnectorRegistry
        ConnectorRegistry.reset()
        ConnectorRegistry.register("sqlserver", SQLServerConnector)
        instance = ConnectorRegistry.create(
            "sqlserver", {"database": "mydb", "host": "localhost"}
        )
        assert isinstance(instance, SQLServerConnector)
        assert instance.config["database"] == "mydb"


def _install_mock_pool(conn: SQLServerConnector, rows: list[tuple]) -> MagicMock:
    """Wire a minimal aioodbc-shaped mock pool that returns ``rows`` from
    the next ``fetchall`` and records the executed query / params on the
    cursor mock for assertions."""
    cur = MagicMock()
    cur.execute = AsyncMock()
    cur.fetchall = AsyncMock(return_value=rows)
    cur_ctx = MagicMock()
    cur_ctx.__aenter__ = AsyncMock(return_value=cur)
    cur_ctx.__aexit__ = AsyncMock(return_value=None)

    inner_conn = MagicMock()
    inner_conn.cursor = MagicMock(return_value=cur_ctx)
    conn_ctx = MagicMock()
    conn_ctx.__aenter__ = AsyncMock(return_value=inner_conn)
    conn_ctx.__aexit__ = AsyncMock(return_value=None)

    pool = MagicMock()
    pool.acquire = MagicMock(return_value=conn_ctx)
    conn._pool = pool
    return cur


class TestListTables:
    """list_tables must return the schema-qualified canonical form so
    the agent can paste the result straight into an exec_sqlserver call
    without guessing how to quote ``[schema].[table]``."""

    def test_returns_dict_shape_with_bracket_quoted_qualified_name(self):
        conn = SQLServerConnector({"database": "test"})  # default schema = dbo
        _install_mock_pool(conn, [("customers",), ("orders",)])

        items = asyncio.run(conn.list_tables())

        assert items == [
            {
                "name": "customers",
                "schema": "dbo",
                "fully_qualified": "[dbo].[customers]",
            },
            {
                "name": "orders",
                "schema": "dbo",
                "fully_qualified": "[dbo].[orders]",
            },
        ]

    def test_honours_explicit_schema_argument(self):
        conn = SQLServerConnector({"database": "test", "schema": "dbo"})
        cur = _install_mock_pool(conn, [("widgets",)])

        items = asyncio.run(
            conn.list_tables(schema="sales")
        )

        # Qualification follows the explicit arg, not the connector default.
        assert items == [
            {
                "name": "widgets",
                "schema": "sales",
                "fully_qualified": "[sales].[widgets]",
            }
        ]
        # Query was parameterized with the explicit schema.
        args, _ = cur.execute.call_args
        assert args[1] == "sales"

    def test_empty_listing_returns_empty_list(self):
        conn = SQLServerConnector({"database": "test"})
        _install_mock_pool(conn, [])

        items = asyncio.run(conn.list_tables())

        assert items == []


class TestFormatBytes:
    def test_bytes(self):
        from datalic_sqlserver.connector import _format_bytes
        assert _format_bytes(500) == "500 B"

    def test_kilobytes(self):
        from datalic_sqlserver.connector import _format_bytes
        assert "KB" in _format_bytes(2048)

    def test_zero(self):
        from datalic_sqlserver.connector import _format_bytes
        assert _format_bytes(0) == "0 B"
