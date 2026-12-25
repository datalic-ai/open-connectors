"""Unit tests for Databricks connector (no database connection required)."""

import asyncio
from typing import Any, List, Optional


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
from datalic_databricks import DatabricksConnector, CAPABILITIES


def _run(coro):
    return asyncio.new_event_loop().run_until_complete(coro)


class _StubCursor:
    """Records executed queries and returns canned ``fetchall`` rows."""

    def __init__(self, fetch_response: Optional[List[Any]] = None):
        self._fetch_response = fetch_response
        self.queries: List[str] = []
        self.description = None
        self.rowcount = -1

    def execute(self, query: str, *args):
        self.queries.append(query)

    def fetchall(self):
        return list(self._fetch_response or [])

    def close(self):
        pass


class _StubConn:
    def __init__(self, cursor: _StubCursor):
        self._cursor = cursor

    def cursor(self) -> _StubCursor:
        return self._cursor


class TestCapabilities:
    def test_explain_enabled(self):
        assert CAPABILITIES.explain is True

    def test_table_stats_enabled(self):
        assert CAPABILITIES.table_stats is True

    def test_ddl_enabled(self):
        assert CAPABILITIES.ddl is True

    def test_database_stats_enabled(self):
        assert CAPABILITIES.database_stats is True

    def test_sample_enabled(self):
        assert CAPABILITIES.sample is True

    def test_indexes_disabled(self):
        assert CAPABILITIES.indexes is False

    def test_slow_queries_disabled(self):
        assert CAPABILITIES.slow_queries is False

    def test_running_queries_disabled(self):
        assert CAPABILITIES.running_queries is False

    def test_it_does_not_write(self):
        # Databricks now exposes editable-grid row writes (SupportsRowWrite).
        assert CAPABILITIES.write is False


class TestProtocolCompliance:
    def test_is_database_connector(self):
        conn = DatabricksConnector({"server_hostname": "host", "http_path": "/sql"})
        assert isinstance(conn, DatabaseConnector)

    def test_supports_explain(self):
        conn = DatabricksConnector({"server_hostname": "host", "http_path": "/sql"})
        assert isinstance(conn, SupportsExplain)

    def test_supports_table_stats(self):
        conn = DatabricksConnector({"server_hostname": "host", "http_path": "/sql"})
        assert isinstance(conn, SupportsTableStats)

    def test_supports_ddl(self):
        conn = DatabricksConnector({"server_hostname": "host", "http_path": "/sql"})
        assert isinstance(conn, SupportsDDL)

    def test_supports_sample(self):
        conn = DatabricksConnector({"server_hostname": "host", "http_path": "/sql"})
        assert isinstance(conn, SupportsSample)

    def test_not_supports_indexes(self):
        conn = DatabricksConnector({"server_hostname": "host", "http_path": "/sql"})
        assert not isinstance(conn, SupportsIndexes)

    def test_not_supports_slow_queries(self):
        conn = DatabricksConnector({"server_hostname": "host", "http_path": "/sql"})
        assert not isinstance(conn, SupportsSlowQueries)

    def test_not_supports_running_queries(self):
        conn = DatabricksConnector({"server_hostname": "host", "http_path": "/sql"})
        assert not isinstance(conn, SupportsRunningQueries)


class TestInit:
    def test_catalog_defaults_to_main(self):
        conn = DatabricksConnector({"server_hostname": "host", "http_path": "/sql"})
        assert conn._catalog == "main"

    def test_catalog_from_config(self):
        conn = DatabricksConnector({"server_hostname": "host", "http_path": "/sql", "catalog": "unity"})
        assert conn._catalog == "unity"

    def test_schema_defaults_to_default(self):
        conn = DatabricksConnector({"server_hostname": "host", "http_path": "/sql"})
        assert conn._schema == "default"

    def test_schema_from_config(self):
        conn = DatabricksConnector({"server_hostname": "host", "http_path": "/sql", "schema": "bronze"})
        assert conn._schema == "bronze"

    def test_config_preserved(self):
        cfg = {"server_hostname": "host", "http_path": "/sql", "access_token": "tok"}
        conn = DatabricksConnector(cfg)
        assert conn.config is cfg

    def test_database_type(self):
        conn = DatabricksConnector({"server_hostname": "host", "http_path": "/sql"})
        assert conn.database_type == "databricks"

    def test_conn_initially_none(self):
        conn = DatabricksConnector({"server_hostname": "host", "http_path": "/sql"})
        assert conn._conn is None


class TestEntryPoint:
    def test_connector_registered(self):
        """Verify entry_points registration works."""
        from datalic_db_core import ConnectorRegistry
        ConnectorRegistry.reset()
        ConnectorRegistry.register("databricks", DatabricksConnector)
        assert ConnectorRegistry.is_available("databricks")
        cls = ConnectorRegistry.get("databricks")
        assert cls is DatabricksConnector

    def test_create_from_registry(self):
        from datalic_db_core import ConnectorRegistry
        ConnectorRegistry.reset()
        ConnectorRegistry.register("databricks", DatabricksConnector)
        instance = ConnectorRegistry.create("databricks", {"server_hostname": "host", "http_path": "/sql"})
        assert isinstance(instance, DatabricksConnector)
        assert instance.config["server_hostname"] == "host"


class TestListTables:
    """Pin the schema-qualified ``list_tables`` shape.

    ``SHOW TABLES IN <catalog>.<schema>`` returns rows shaped
    ``(database, tableName, isTemporary, ...)``; the connector reads
    ``r[1]`` for the bare name. These tests use a stub cursor so the
    Databricks driver isn't required.
    """

    def _connector(
        self,
        *,
        catalog: str | None = "main",
        schema: str = "default",
        rows: Optional[List[Any]] = None,
    ) -> DatabricksConnector:
        cfg: dict[str, Any] = {
            "server_hostname": "x.cloud.databricks.com",
            "http_path": "/sql/1.0/x",
            "schema": schema,
        }
        if catalog is not None:
            cfg["catalog"] = catalog
        c = DatabricksConnector(cfg)
        c._conn = _StubConn(_StubCursor(fetch_response=rows))
        if catalog is None:
            # Reflect a deployment without Unity Catalog in scope.
            c._catalog = None
        return c

    def test_returns_three_part_qualified_form_under_unity_catalog(self):
        """With a catalog in scope, the qualified form is Spark-SQL's
        backtick-quoted 3-part name — the canonical Unity Catalog
        spelling that drops verbatim into ``exec_databricks``."""
        c = self._connector(
            catalog="unity",
            schema="bronze",
            rows=[("bronze", "sales", False), ("bronze", "orders", False)],
        )
        items = _run(c.list_tables())
        assert items == [
            {
                "name": "sales",
                "schema": "bronze",
                "fully_qualified": "`unity`.`bronze`.`sales`",
            },
            {
                "name": "orders",
                "schema": "bronze",
                "fully_qualified": "`unity`.`bronze`.`orders`",
            },
        ]

    def test_falls_back_to_two_part_when_no_catalog_tracked(self):
        """Older Hive metastore deployments have no catalog in scope;
        the qualified form is then 2-part ``schema.table``."""
        c = self._connector(
            catalog=None,
            schema="default",
            rows=[("default", "events", False)],
        )
        items = _run(c.list_tables())
        assert items == [
            {
                "name": "events",
                "schema": "default",
                "fully_qualified": "`default`.`events`",
            }
        ]

    def test_explicit_schema_arg_overrides_connector_default(self):
        """When the caller asks for a specific schema, qualification
        follows that scope — not the connector's default schema."""
        c = self._connector(
            catalog="unity",
            schema="bronze",
            rows=[("silver", "orders", False)],
        )
        items = _run(c.list_tables(schema="silver"))
        assert items == [
            {
                "name": "orders",
                "schema": "silver",
                "fully_qualified": "`unity`.`silver`.`orders`",
            }
        ]
        # Catalog stays as the connector's; only schema is overridden.
        executed = c._conn._cursor.queries
        assert executed == ["SHOW TABLES IN unity.silver"]

    def test_two_part_show_tables_query_when_no_catalog(self):
        """No catalog in scope must not emit a stray dot in the SQL."""
        c = self._connector(catalog=None, schema="bronze", rows=[])
        _run(c.list_tables())
        assert c._conn._cursor.queries == ["SHOW TABLES IN bronze"]
