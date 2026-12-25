"""Unit tests for InfluxDB connector (no database connection required)."""

import asyncio
from unittest.mock import MagicMock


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
from datalic_influxdb import InfluxDBConnector, CAPABILITIES


def _run(coro):
    return asyncio.run(coro)


def _stub_client_with_measurements(names):
    """Build a fake influxdb client whose query_api().query() yields the
    given measurement names, mirroring schema.measurements() output."""
    records = [MagicMock(get_value=MagicMock(return_value=n)) for n in names]
    table = MagicMock(records=records)
    query_api = MagicMock()
    query_api.query = MagicMock(return_value=[table])
    client = MagicMock()
    client.query_api = MagicMock(return_value=query_api)
    return client


class TestCapabilities:
    def test_table_stats_enabled(self):
        assert CAPABILITIES.table_stats is True

    def test_database_stats_enabled(self):
        assert CAPABILITIES.database_stats is True

    def test_sample_enabled(self):
        assert CAPABILITIES.sample is True

    def test_explain_disabled(self):
        assert CAPABILITIES.explain is False

    def test_indexes_disabled(self):
        assert CAPABILITIES.indexes is False

    def test_ddl_disabled(self):
        assert CAPABILITIES.ddl is False

    def test_slow_queries_disabled(self):
        assert CAPABILITIES.slow_queries is False

    def test_running_queries_disabled(self):
        assert CAPABILITIES.running_queries is False

    def test_write_disabled(self):
        assert CAPABILITIES.write is False


class TestProtocolCompliance:
    def test_is_database_connector(self):
        conn = InfluxDBConnector({"org": "myorg", "bucket": "mybucket"})
        assert isinstance(conn, DatabaseConnector)

    def test_supports_table_stats(self):
        conn = InfluxDBConnector({"org": "myorg", "bucket": "mybucket"})
        assert isinstance(conn, SupportsTableStats)

    def test_supports_sample(self):
        conn = InfluxDBConnector({"org": "myorg", "bucket": "mybucket"})
        assert isinstance(conn, SupportsSample)

    def test_not_supports_explain(self):
        conn = InfluxDBConnector({"org": "myorg", "bucket": "mybucket"})
        assert not isinstance(conn, SupportsExplain)

    def test_not_supports_indexes(self):
        conn = InfluxDBConnector({"org": "myorg", "bucket": "mybucket"})
        assert not isinstance(conn, SupportsIndexes)

    def test_not_supports_ddl(self):
        conn = InfluxDBConnector({"org": "myorg", "bucket": "mybucket"})
        assert not isinstance(conn, SupportsDDL)

    def test_not_supports_slow_queries(self):
        conn = InfluxDBConnector({"org": "myorg", "bucket": "mybucket"})
        assert not isinstance(conn, SupportsSlowQueries)

    def test_not_supports_running_queries(self):
        conn = InfluxDBConnector({"org": "myorg", "bucket": "mybucket"})
        assert not isinstance(conn, SupportsRunningQueries)


class TestInit:
    def test_org_from_config(self):
        conn = InfluxDBConnector({"org": "myorg", "bucket": "mybucket"})
        assert conn._org == "myorg"

    def test_org_default_empty(self):
        conn = InfluxDBConnector({})
        assert conn._org == ""

    def test_bucket_from_config(self):
        conn = InfluxDBConnector({"org": "myorg", "bucket": "mybucket"})
        assert conn._bucket == "mybucket"

    def test_bucket_default_empty(self):
        conn = InfluxDBConnector({})
        assert conn._bucket == ""

    def test_config_preserved(self):
        cfg = {"org": "myorg", "bucket": "mybucket", "url": "http://localhost:8086"}
        conn = InfluxDBConnector(cfg)
        assert conn.config is cfg

    def test_database_type(self):
        conn = InfluxDBConnector({"org": "myorg", "bucket": "mybucket"})
        assert conn.database_type == "influxdb"

    def test_client_initially_none(self):
        conn = InfluxDBConnector({"org": "myorg", "bucket": "mybucket"})
        assert conn._client is None


class TestEntryPoint:
    def test_connector_registered(self):
        """Verify entry_points registration works."""
        from datalic_db_core import ConnectorRegistry
        ConnectorRegistry.reset()
        ConnectorRegistry.register("influxdb", InfluxDBConnector)
        assert ConnectorRegistry.is_available("influxdb")
        cls = ConnectorRegistry.get("influxdb")
        assert cls is InfluxDBConnector

    def test_create_from_registry(self):
        from datalic_db_core import ConnectorRegistry
        ConnectorRegistry.reset()
        ConnectorRegistry.register("influxdb", InfluxDBConnector)
        instance = ConnectorRegistry.create("influxdb", {"org": "myorg", "bucket": "mybucket"})
        assert isinstance(instance, InfluxDBConnector)
        assert instance.config["org"] == "myorg"


class TestListTables:
    """list_tables returns ``[{name, schema, fully_qualified}]`` so the
    cross-driver agent tool reads the same shape from every per-DB
    connector. The bucket acts as the schema for InfluxDB v2."""

    def test_returns_dict_shape_with_bucket_as_schema(self):
        conn = InfluxDBConnector({"org": "myorg", "bucket": "metrics"})
        conn._client = _stub_client_with_measurements(["cpu", "mem"])
        items = _run(conn.list_tables())
        assert items == [
            {"name": "cpu", "schema": "metrics",
             "fully_qualified": "metrics.cpu"},
            {"name": "mem", "schema": "metrics",
             "fully_qualified": "metrics.mem"},
        ]

    def test_explicit_schema_arg_overrides_default_bucket(self):
        conn = InfluxDBConnector({"org": "myorg", "bucket": "metrics"})
        conn._client = _stub_client_with_measurements(["http_requests"])
        items = _run(conn.list_tables(schema="other_bucket"))
        assert items == [
            {
                "name": "http_requests",
                "schema": "other_bucket",
                "fully_qualified": "other_bucket.http_requests",
            }
        ]

    def test_no_bucket_falls_back_to_none_schema(self):
        """When neither the connector nor the caller specifies a bucket,
        schema is ``None`` and ``fully_qualified`` falls back to the
        bare measurement name — the cross-driver tool can still read it
        without special-casing."""
        conn = InfluxDBConnector({"org": "myorg"})
        # Bypass validate_identifier-on-empty by stubbing the path that
        # produces names; the connector's bucket guard happens before
        # query, so this exercises the post-query no-bucket branch only.
        conn._client = _stub_client_with_measurements(["cpu"])
        conn._bucket = None  # type: ignore[assignment]
        # validate_identifier rejects empty strings; passing schema=None
        # with _bucket=None raises before the query, so to exercise the
        # fallback we monkeypatch validate_identifier away for this call.
        from datalic_influxdb import connector as _mod
        original = _mod.validate_identifier
        _mod.validate_identifier = lambda *a, **k: None
        try:
            items = _run(conn.list_tables())
        finally:
            _mod.validate_identifier = original
        assert items == [
            {"name": "cpu", "schema": None, "fully_qualified": "cpu"},
        ]

    def test_results_are_sorted(self):
        conn = InfluxDBConnector({"org": "myorg", "bucket": "metrics"})
        conn._client = _stub_client_with_measurements(["zeta", "alpha", "mu"])
        items = _run(conn.list_tables())
        assert [it["name"] for it in items] == ["alpha", "mu", "zeta"]
