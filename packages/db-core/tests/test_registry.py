"""Tests for connector registry."""

from datalic_db_core.registry import ConnectorRegistry
from datalic_db_core.models import QueryResponse, SchemaResponse, DatabaseStats


class FakeConnector:
    database_type = "fake"

    def __init__(self, config):
        self.config = config

    async def connect(self): pass
    async def disconnect(self): pass
    async def test_connection(self): return True
    async def list_tables(self, schema=None): return []
    async def describe_table(self, table, schema=None): return SchemaResponse()
    async def execute(self, query, max_rows=1000, timeout_seconds=None): return QueryResponse()
    async def get_version(self): return "1.0"
    async def get_database_stats(self): return DatabaseStats()


class TestConnectorRegistry:
    def setup_method(self):
        ConnectorRegistry.reset()

    def test_manual_register(self):
        ConnectorRegistry.register("fake", FakeConnector)
        assert ConnectorRegistry.is_available("fake")

    def test_get_registered(self):
        ConnectorRegistry.register("fake", FakeConnector)
        cls = ConnectorRegistry.get("fake")
        assert cls is FakeConnector

    def test_get_unregistered_returns_none(self):
        assert ConnectorRegistry.get("nonexistent") is None

    def test_create_instance(self):
        ConnectorRegistry.register("fake", FakeConnector)
        instance = ConnectorRegistry.create("fake", {"host": "localhost"})
        assert isinstance(instance, FakeConnector)
        assert instance.config["host"] == "localhost"

    def test_create_unknown_raises(self):
        import pytest
        with pytest.raises(ValueError, match="No connector for 'unknown'"):
            ConnectorRegistry.create("unknown", {})

    def test_list_available(self):
        ConnectorRegistry.register("alpha", FakeConnector)
        ConnectorRegistry.register("beta", FakeConnector)
        available = ConnectorRegistry.list_available()
        assert "alpha" in available
        assert "beta" in available

    def test_is_available_false(self):
        assert ConnectorRegistry.is_available("nonexistent") is False

    def test_reset(self):
        ConnectorRegistry.register("fake", FakeConnector)
        assert ConnectorRegistry.is_available("fake")
        ConnectorRegistry.reset()
        assert ConnectorRegistry.is_available("fake") is False
