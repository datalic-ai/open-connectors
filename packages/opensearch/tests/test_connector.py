"""Unit tests for OpenSearch connector (no database connection required)."""


from datalic_db_core import (
    DatabaseConnector,
    SupportsExplain,
    SupportsIndexes,
    SupportsTableStats,
    SupportsDDL,
    SupportsSample,
    SupportsSlowQueries,
    SupportsRunningQueries,
)
from datalic_opensearch import OpenSearchConnector, CAPABILITIES


class TestCapabilities:
    def test_table_stats_enabled(self):
        assert CAPABILITIES.table_stats is True

    def test_database_stats_enabled(self):
        assert CAPABILITIES.database_stats is True

    def test_sample_enabled(self):
        assert CAPABILITIES.sample is True

    def test_aggregation_enabled(self):
        assert CAPABILITIES.aggregation is True

    def test_full_text_search_enabled(self):
        assert CAPABILITIES.full_text_search is True

    def test_explain_not_declared(self):
        assert not getattr(CAPABILITIES, "explain", False)

    def test_indexes_not_declared(self):
        assert not getattr(CAPABILITIES, "indexes", False)

    def test_ddl_not_declared(self):
        assert not getattr(CAPABILITIES, "ddl", False)

    def test_vector_search_not_declared(self):
        assert not getattr(CAPABILITIES, "vector_search", False)


class TestProtocolCompliance:
    def test_is_database_connector(self):
        conn = OpenSearchConnector({"host": "localhost"})
        assert isinstance(conn, DatabaseConnector)

    def test_supports_table_stats(self):
        conn = OpenSearchConnector({"host": "localhost"})
        assert isinstance(conn, SupportsTableStats)

    def test_supports_sample(self):
        conn = OpenSearchConnector({"host": "localhost"})
        assert isinstance(conn, SupportsSample)

    def test_does_not_support_explain(self):
        conn = OpenSearchConnector({"host": "localhost"})
        assert not isinstance(conn, SupportsExplain)

    def test_does_not_support_indexes(self):
        conn = OpenSearchConnector({"host": "localhost"})
        assert not isinstance(conn, SupportsIndexes)

    def test_does_not_support_ddl(self):
        conn = OpenSearchConnector({"host": "localhost"})
        assert not isinstance(conn, SupportsDDL)

    def test_does_not_support_slow_queries(self):
        conn = OpenSearchConnector({"host": "localhost"})
        assert not isinstance(conn, SupportsSlowQueries)

    def test_does_not_support_running_queries(self):
        conn = OpenSearchConnector({"host": "localhost"})
        assert not isinstance(conn, SupportsRunningQueries)


class TestInit:
    def test_host_default(self):
        conn = OpenSearchConnector({})
        assert conn.config.get("host", "localhost") == "localhost"

    def test_port_default(self):
        conn = OpenSearchConnector({})
        assert conn.config.get("port", 9200) == 9200

    def test_custom_config(self):
        cfg = {
            "host": "opensearch.example.com",
            "port": 9201,
            "username": "admin",
            "password": "secret",
            "use_ssl": True,
            "verify_certs": False,
        }
        conn = OpenSearchConnector(cfg)
        assert conn.config["host"] == "opensearch.example.com"
        assert conn.config["port"] == 9201
        assert conn.config["use_ssl"] is True

    def test_aws_config(self):
        cfg = {
            "host": "search-my-domain.us-east-1.es.amazonaws.com",
            "port": 443,
            "use_ssl": True,
            "aws_region": "us-east-1",
            "aws_service": "es",
        }
        conn = OpenSearchConnector(cfg)
        assert conn.config["aws_region"] == "us-east-1"
        assert conn.config["aws_service"] == "es"

    def test_database_type(self):
        conn = OpenSearchConnector({})
        assert conn.database_type == "opensearch"

    def test_config_preserved(self):
        cfg = {"host": "localhost", "port": 9200}
        conn = OpenSearchConnector(cfg)
        assert conn.config is cfg

    def test_client_initially_none(self):
        conn = OpenSearchConnector({})
        assert conn._client is None


class TestEntryPoint:
    def test_connector_registered(self):
        from datalic_db_core import ConnectorRegistry
        ConnectorRegistry.reset()
        ConnectorRegistry.register("opensearch", OpenSearchConnector)
        assert ConnectorRegistry.is_available("opensearch")
        cls = ConnectorRegistry.get("opensearch")
        assert cls is OpenSearchConnector

    def test_create_from_registry(self):
        from datalic_db_core import ConnectorRegistry
        ConnectorRegistry.reset()
        ConnectorRegistry.register("opensearch", OpenSearchConnector)
        instance = ConnectorRegistry.create(
            "opensearch", {"host": "localhost", "port": 9200}
        )
        assert isinstance(instance, OpenSearchConnector)
        assert instance.config["host"] == "localhost"
