"""Unit tests for BigQuery connector (no database connection required)."""


from datalic_db_core import (
    DatabaseConnector,
    SupportsTableStats,
    SupportsSample,
)
from datalic_bigquery import BigQueryConnector, CAPABILITIES


class TestCapabilities:
    def test_table_stats_enabled(self):
        assert CAPABILITIES.table_stats is True

    def test_database_stats_enabled(self):
        assert CAPABILITIES.database_stats is True

    def test_sample_enabled(self):
        assert CAPABILITIES.sample is True

    def test_validate_query_enabled(self):
        assert CAPABILITIES.validate_query is True

    def test_it_does_not_write(self):
        assert CAPABILITIES.write is False

    def test_explain_disabled(self):
        assert CAPABILITIES.explain is False

    def test_indexes_disabled(self):
        assert CAPABILITIES.indexes is False

    def test_slow_queries_disabled(self):
        assert CAPABILITIES.slow_queries is False


class TestProtocolCompliance:
    def test_is_database_connector(self):
        conn = BigQueryConnector({"project": "test-project"})
        assert isinstance(conn, DatabaseConnector)

    def test_supports_table_stats(self):
        conn = BigQueryConnector({"project": "test-project"})
        assert isinstance(conn, SupportsTableStats)

    def test_supports_sample(self):
        conn = BigQueryConnector({"project": "test-project"})
        assert isinstance(conn, SupportsSample)


class TestInit:
    def test_project_stored(self):
        conn = BigQueryConnector({"project": "my-project"})
        assert conn._project == "my-project"

    def test_dataset_stored(self):
        conn = BigQueryConnector({"project": "p", "dataset": "my_dataset"})
        assert conn._dataset == "my_dataset"

    def test_default_location(self):
        conn = BigQueryConnector({"project": "p"})
        assert conn._location == "US"

    def test_custom_location(self):
        conn = BigQueryConnector({"project": "p", "location": "EU"})
        assert conn._location == "EU"

    def test_database_type(self):
        conn = BigQueryConnector({"project": "test-project"})
        assert conn.database_type == "bigquery"

    def test_config_preserved(self):
        cfg = {"project": "p", "dataset": "d"}
        conn = BigQueryConnector(cfg)
        assert conn.config is cfg

    def test_client_initially_none(self):
        conn = BigQueryConnector({"project": "test-project"})
        assert conn._client is None


class TestEntryPoint:
    def test_connector_registered(self):
        from datalic_db_core import ConnectorRegistry
        ConnectorRegistry.reset()
        ConnectorRegistry.register("bigquery", BigQueryConnector)
        assert ConnectorRegistry.is_available("bigquery")
        cls = ConnectorRegistry.get("bigquery")
        assert cls is BigQueryConnector

    def test_create_from_registry(self):
        from datalic_db_core import ConnectorRegistry
        ConnectorRegistry.reset()
        ConnectorRegistry.register("bigquery", BigQueryConnector)
        instance = ConnectorRegistry.create(
            "bigquery", {"project": "my-project", "dataset": "ds"}
        )
        assert isinstance(instance, BigQueryConnector)
        assert instance.config["project"] == "my-project"


class TestFormatBytes:
    def test_bytes(self):
        from datalic_bigquery.connector import _format_bytes
        assert _format_bytes(500) == "500 B"

    def test_kilobytes(self):
        from datalic_bigquery.connector import _format_bytes
        assert "KB" in _format_bytes(2048)

    def test_zero(self):
        from datalic_bigquery.connector import _format_bytes
        assert _format_bytes(0) == "0 B"
