"""Unit tests for Trino connector (no database connection required)."""

import asyncio


from datalic_db_core import (
    DatabaseConnector,
    SupportsExplain,
    SupportsIndexes,
    SupportsTableStats,
    SupportsRunningQueries,
    SupportsSample,
    SupportsDDL,
    SupportsSlowQueries,
)
from datalic_trino import TrinoConnector, CAPABILITIES


def _run(coro):
    return asyncio.get_event_loop().run_until_complete(coro)


class TestCapabilities:
    def test_explain_enabled(self):
        assert CAPABILITIES.explain is True

    def test_table_stats_enabled(self):
        assert CAPABILITIES.table_stats is True

    def test_sample_enabled(self):
        assert CAPABILITIES.sample is True

    def test_indexes_not_declared(self):
        assert not getattr(CAPABILITIES, "indexes", False)

    def test_ddl_not_declared(self):
        assert not getattr(CAPABILITIES, "ddl", False)

    def test_running_queries_not_declared(self):
        assert not getattr(CAPABILITIES, "running_queries", False)

    def test_slow_queries_not_declared(self):
        assert not getattr(CAPABILITIES, "slow_queries", False)

    def test_database_stats_default_true(self):
        assert CAPABILITIES.database_stats is True


class TestProtocolCompliance:
    def test_is_database_connector(self):
        conn = TrinoConnector({"host": "localhost"})
        assert isinstance(conn, DatabaseConnector)

    def test_supports_explain(self):
        conn = TrinoConnector({"host": "localhost"})
        assert isinstance(conn, SupportsExplain)

    def test_supports_table_stats(self):
        conn = TrinoConnector({"host": "localhost"})
        assert isinstance(conn, SupportsTableStats)

    def test_supports_sample(self):
        conn = TrinoConnector({"host": "localhost"})
        assert isinstance(conn, SupportsSample)

    def test_does_not_support_indexes(self):
        conn = TrinoConnector({"host": "localhost"})
        assert not isinstance(conn, SupportsIndexes)

    def test_does_not_support_ddl(self):
        conn = TrinoConnector({"host": "localhost"})
        assert not isinstance(conn, SupportsDDL)

    def test_does_not_support_slow_queries(self):
        conn = TrinoConnector({"host": "localhost"})
        assert not isinstance(conn, SupportsSlowQueries)

    def test_does_not_support_running_queries(self):
        conn = TrinoConnector({"host": "localhost"})
        assert not isinstance(conn, SupportsRunningQueries)


class TestInit:
    def test_host_default(self):
        conn = TrinoConnector({})
        assert conn._host == "localhost"

    def test_port_default(self):
        conn = TrinoConnector({})
        assert conn._port == 8080

    def test_catalog_default(self):
        conn = TrinoConnector({})
        assert conn._catalog == "memory"

    def test_schema_default(self):
        conn = TrinoConnector({})
        assert conn._schema == "default"

    def test_http_scheme_default(self):
        conn = TrinoConnector({})
        assert conn._http_scheme == "http"

    def test_user_default(self):
        conn = TrinoConnector({})
        assert conn._user == "datalic"

    def test_custom_config(self):
        cfg = {
            "host": "trino.example.com", "port": 443,
            "catalog": "hive", "schema": "prod",
            "http_scheme": "https", "user": "admin",
        }
        conn = TrinoConnector(cfg)
        assert conn._host == "trino.example.com"
        assert conn._port == 443
        assert conn._catalog == "hive"
        assert conn._schema == "prod"
        assert conn._http_scheme == "https"
        assert conn._user == "admin"

    def test_database_type(self):
        conn = TrinoConnector({})
        assert conn.database_type == "trino"

    def test_config_preserved(self):
        cfg = {"host": "localhost"}
        conn = TrinoConnector(cfg)
        assert conn.config is cfg

    def test_connection_initially_none(self):
        conn = TrinoConnector({})
        assert conn._conn is None


class TestEntryPoint:
    def test_connector_registered(self):
        from datalic_db_core import ConnectorRegistry
        ConnectorRegistry.reset()
        ConnectorRegistry.register("trino", TrinoConnector)
        assert ConnectorRegistry.is_available("trino")
        cls = ConnectorRegistry.get("trino")
        assert cls is TrinoConnector

    def test_create_from_registry(self):
        from datalic_db_core import ConnectorRegistry
        ConnectorRegistry.reset()
        ConnectorRegistry.register("trino", TrinoConnector)
        instance = ConnectorRegistry.create("trino", {"host": "localhost", "catalog": "hive"})
        assert isinstance(instance, TrinoConnector)
        assert instance.config["catalog"] == "hive"


class TestListTables:
    """``list_tables`` returns the dialect-quoted canonical form.

    Symptom this pins: the agent kept issuing ``exec_trino`` with
    ``FROM orders`` against a connection whose tables live in
    ``hive.prod``. Surfacing the qualified form directly in the
    tool result stops the guessing loop. Mirrors the matching
    change in datalic-duckdb.
    """

    @staticmethod
    def _stub_run(conn, rows):
        async def _fake(_sql):
            return rows
        conn._run = _fake  # type: ignore[method-assign]

    def test_list_tables_three_part_qualification_when_catalog_present(self):
        conn = TrinoConnector({"catalog": "hive", "schema": "prod"})
        self._stub_run(conn, [("orders",), ("customers",)])
        items = _run(conn.list_tables())
        # Sorted, three-part, ANSI double-quoted.
        assert items == [
            {
                "name": "customers",
                "schema": "prod",
                "fully_qualified": '"hive"."prod"."customers"',
            },
            {
                "name": "orders",
                "schema": "prod",
                "fully_qualified": '"hive"."prod"."orders"',
            },
        ]

    def test_list_tables_two_part_qualification_when_catalog_absent(self):
        conn = TrinoConnector({"schema": "prod"})
        # Simulate a connector without a tracked catalog.
        conn._catalog = None  # type: ignore[assignment]
        self._stub_run(conn, [("orders",)])
        items = _run(conn.list_tables())
        assert items == [
            {
                "name": "orders",
                "schema": "prod",
                "fully_qualified": '"prod"."orders"',
            }
        ]

    def test_list_tables_explicit_schema_arg_overrides_default(self):
        conn = TrinoConnector({"catalog": "hive", "schema": "default_schema"})
        self._stub_run(conn, [("widgets",)])
        items = _run(conn.list_tables(schema="staging"))
        assert items[0]["schema"] == "staging"
        assert items[0]["fully_qualified"] == '"hive"."staging"."widgets"'
        # Connector default is NOT mixed in.
        assert not any(it["schema"] == "default_schema" for it in items)

    def test_list_tables_empty_result_returns_empty_list(self):
        conn = TrinoConnector({"catalog": "hive", "schema": "prod"})
        self._stub_run(conn, [])
        assert _run(conn.list_tables()) == []
