"""Unit tests for Elasticsearch connector (no database connection required)."""

import asyncio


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
from datalic_elasticsearch import ElasticsearchConnector, CAPABILITIES


def _run(coro):
    return asyncio.new_event_loop().run_until_complete(coro)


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

    def test_vector_search_enabled(self):
        assert CAPABILITIES.vector_search is True

    def test_explain_not_declared(self):
        assert not getattr(CAPABILITIES, "explain", False)

    def test_indexes_not_declared(self):
        assert not getattr(CAPABILITIES, "indexes", False)

    def test_ddl_not_declared(self):
        assert not getattr(CAPABILITIES, "ddl", False)


class TestProtocolCompliance:
    def test_is_database_connector(self):
        conn = ElasticsearchConnector({"host": "localhost"})
        assert isinstance(conn, DatabaseConnector)

    def test_supports_table_stats(self):
        conn = ElasticsearchConnector({"host": "localhost"})
        assert isinstance(conn, SupportsTableStats)

    def test_supports_sample(self):
        conn = ElasticsearchConnector({"host": "localhost"})
        assert isinstance(conn, SupportsSample)

    def test_does_not_support_explain(self):
        conn = ElasticsearchConnector({"host": "localhost"})
        assert not isinstance(conn, SupportsExplain)

    def test_does_not_support_indexes(self):
        conn = ElasticsearchConnector({"host": "localhost"})
        assert not isinstance(conn, SupportsIndexes)

    def test_does_not_support_ddl(self):
        conn = ElasticsearchConnector({"host": "localhost"})
        assert not isinstance(conn, SupportsDDL)

    def test_does_not_support_slow_queries(self):
        conn = ElasticsearchConnector({"host": "localhost"})
        assert not isinstance(conn, SupportsSlowQueries)

    def test_does_not_support_running_queries(self):
        conn = ElasticsearchConnector({"host": "localhost"})
        assert not isinstance(conn, SupportsRunningQueries)


class TestInit:
    def test_host_config(self):
        conn = ElasticsearchConnector({"host": "eshost", "port": 9200})
        assert conn.config["host"] == "eshost"
        assert conn.config["port"] == 9200

    def test_cloud_id_config(self):
        conn = ElasticsearchConnector({"cloud_id": "my-deployment:abc123"})
        assert conn.config["cloud_id"] == "my-deployment:abc123"

    def test_database_type(self):
        conn = ElasticsearchConnector({})
        assert conn.database_type == "elasticsearch"

    def test_config_preserved(self):
        cfg = {"host": "localhost", "port": 9200, "api_key": "secret"}
        conn = ElasticsearchConnector(cfg)
        assert conn.config is cfg

    def test_client_initially_none(self):
        conn = ElasticsearchConnector({})
        assert conn._client is None


class TestEntryPoint:
    def test_connector_registered(self):
        """Verify entry_points registration works."""
        from datalic_db_core import ConnectorRegistry
        ConnectorRegistry.reset()
        ConnectorRegistry.register("elasticsearch", ElasticsearchConnector)
        assert ConnectorRegistry.is_available("elasticsearch")
        cls = ConnectorRegistry.get("elasticsearch")
        assert cls is ElasticsearchConnector

    def test_create_from_registry(self):
        from datalic_db_core import ConnectorRegistry
        ConnectorRegistry.reset()
        ConnectorRegistry.register("elasticsearch", ElasticsearchConnector)
        instance = ConnectorRegistry.create(
            "elasticsearch", {"host": "localhost", "port": 9200}
        )
        assert isinstance(instance, ElasticsearchConnector)
        assert instance.config["host"] == "localhost"


class TestListTables:
    """``list_tables`` returns the contract dict shape.

    Mirrors the merged datalic-duckdb change: ``list_tables`` now
    returns ``[{name, schema, fully_qualified}]`` for cross-driver
    uniformity. ES has no logical schema — indexes are top-level
    identifiers — so ``schema=None`` and ``fully_qualified=name``.
    """

    def test_list_tables_returns_contract_dict_shape_from_cat_indices(self):
        """Happy path: cat.indices succeeds and each entry is wrapped
        in the contract dict with ``schema=None`` and
        ``fully_qualified`` equal to the bare index name."""

        class _StubClient:
            class cat:
                @staticmethod
                async def indices(format, h):
                    return [
                        {"index": "orders"},
                        {"index": "customers"},
                    ]

        c = ElasticsearchConnector({"host": "localhost"})
        c._client = _StubClient()
        items = _run(c.list_tables())
        assert items == [
            {"name": "customers", "schema": None, "fully_qualified": "customers"},
            {"name": "orders", "schema": None, "fully_qualified": "orders"},
        ]

    def test_list_tables_filters_system_indices(self):
        """System indices (``.kibana``, ``.security``, ...) are stripped
        before wrapping into the contract dict."""

        class _StubClient:
            class cat:
                @staticmethod
                async def indices(format, h):
                    return [
                        {"index": "orders"},
                        {"index": ".kibana"},
                        {"index": ".security-7"},
                    ]

        c = ElasticsearchConnector({"host": "localhost"})
        c._client = _StubClient()
        items = _run(c.list_tables())
        assert [it["name"] for it in items] == ["orders"]
        assert all(not it["name"].startswith(".") for it in items)

    def test_list_tables_fully_qualified_equals_name(self):
        """ES has no logical schema (an index IS the namespace), so
        ``fully_qualified`` always equals ``name``. The string is ready
        to drop into a ``_search`` URL path."""

        class _StubClient:
            class cat:
                @staticmethod
                async def indices(format, h):
                    return [{"index": "logs-2026-05"}]

        c = ElasticsearchConnector({"host": "localhost"})
        c._client = _StubClient()
        items = _run(c.list_tables())
        assert len(items) == 1
        item = items[0]
        assert item["schema"] is None
        assert item["fully_qualified"] == item["name"] == "logs-2026-05"

    def test_list_tables_falls_back_to_indices_get_when_cat_fails(self):
        """``cat.indices`` raising falls through to ``indices.get``;
        the dict-shape contract still holds on the fallback path."""

        class _StubClient:
            class cat:
                @staticmethod
                async def indices(format, h):
                    raise RuntimeError("cat.indices unavailable")

            class indices:
                @staticmethod
                async def get(index):
                    return {"orders": {}, ".kibana": {}, "events": {}}

        c = ElasticsearchConnector({"host": "localhost"})
        c._client = _StubClient()
        items = _run(c.list_tables())
        assert items == [
            {"name": "events", "schema": None, "fully_qualified": "events"},
            {"name": "orders", "schema": None, "fully_qualified": "orders"},
        ]

    def test_list_tables_empty_result_returns_empty_list(self):
        """Empty cluster → empty list. No ``None``, no exception."""

        class _StubClient:
            class cat:
                @staticmethod
                async def indices(format, h):
                    return []

        c = ElasticsearchConnector({"host": "localhost"})
        c._client = _StubClient()
        assert _run(c.list_tables()) == []
