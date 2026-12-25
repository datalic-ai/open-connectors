"""Unit tests for Neo4j connector (no database connection required)."""

import asyncio

import pytest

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
from datalic_neo4j import Neo4jConnector, CAPABILITIES


def _run(coro):
    return asyncio.new_event_loop().run_until_complete(coro)


class TestCapabilities:
    def test_explain_enabled(self):
        assert CAPABILITIES.explain is True

    def test_indexes_enabled(self):
        assert CAPABILITIES.indexes is True

    def test_constraints_enabled(self):
        assert CAPABILITIES.constraints is True

    def test_running_queries_enabled(self):
        assert CAPABILITIES.running_queries is True

    def test_sample_enabled(self):
        assert CAPABILITIES.sample is True

    def test_ddl_not_declared(self):
        assert not getattr(CAPABILITIES, "ddl", False)

    def test_slow_queries_not_declared(self):
        assert not getattr(CAPABILITIES, "slow_queries", False)

    def test_table_stats_not_declared(self):
        assert not getattr(CAPABILITIES, "table_stats", False)


class TestProtocolCompliance:
    def test_is_database_connector(self):
        conn = Neo4jConnector({"uri": "bolt://localhost:7687"})
        assert isinstance(conn, DatabaseConnector)

    def test_supports_explain(self):
        conn = Neo4jConnector({"uri": "bolt://localhost:7687"})
        assert isinstance(conn, SupportsExplain)

    def test_supports_indexes(self):
        conn = Neo4jConnector({"uri": "bolt://localhost:7687"})
        assert isinstance(conn, SupportsIndexes)

    def test_supports_running_queries(self):
        conn = Neo4jConnector({"uri": "bolt://localhost:7687"})
        assert isinstance(conn, SupportsRunningQueries)

    def test_supports_sample(self):
        conn = Neo4jConnector({"uri": "bolt://localhost:7687"})
        assert isinstance(conn, SupportsSample)

    def test_does_not_support_ddl(self):
        conn = Neo4jConnector({"uri": "bolt://localhost:7687"})
        assert not isinstance(conn, SupportsDDL)

    def test_does_not_support_slow_queries(self):
        conn = Neo4jConnector({"uri": "bolt://localhost:7687"})
        assert not isinstance(conn, SupportsSlowQueries)

    def test_does_not_support_table_stats(self):
        conn = Neo4jConnector({"uri": "bolt://localhost:7687"})
        assert not isinstance(conn, SupportsTableStats)


class TestInit:
    def test_uri_default(self):
        conn = Neo4jConnector({})
        assert conn._uri == "bolt://localhost:7687"

    def test_username_default(self):
        conn = Neo4jConnector({})
        assert conn._username == "neo4j"

    def test_database_default(self):
        conn = Neo4jConnector({})
        assert conn._database == "neo4j"

    def test_custom_config(self):
        cfg = {
            "uri": "bolt://graphdb:7687",
            "username": "admin",
            "password": "secret",
            "database": "mydb",
            "encrypted": True,
        }
        conn = Neo4jConnector(cfg)
        assert conn._uri == "bolt://graphdb:7687"
        assert conn._username == "admin"
        assert conn._password == "secret"
        assert conn._database == "mydb"
        assert conn._encrypted is True

    def test_database_type(self):
        conn = Neo4jConnector({})
        assert conn.database_type == "neo4j"

    def test_config_preserved(self):
        cfg = {"uri": "bolt://localhost:7687"}
        conn = Neo4jConnector(cfg)
        assert conn.config is cfg

    def test_driver_initially_none(self):
        conn = Neo4jConnector({})
        assert conn._driver is None


class TestValidateLabel:
    def test_valid_label(self):
        assert Neo4jConnector._validate_label("Person") == "Person"

    def test_valid_label_with_underscore(self):
        assert Neo4jConnector._validate_label("My_Label") == "My_Label"

    def test_invalid_label_with_space(self):
        with pytest.raises(ValueError, match="Invalid label"):
            Neo4jConnector._validate_label("My Label")

    def test_invalid_label_with_injection(self):
        with pytest.raises(ValueError, match="Invalid label"):
            Neo4jConnector._validate_label("Label`) DETACH DELETE n //")

    def test_invalid_label_starts_with_number(self):
        with pytest.raises(ValueError, match="Invalid label"):
            Neo4jConnector._validate_label("123Label")


class TestSerializeValue:
    def test_none(self):
        assert Neo4jConnector._serialize_value(None) is None

    def test_string(self):
        assert Neo4jConnector._serialize_value("hello") == "hello"

    def test_integer(self):
        assert Neo4jConnector._serialize_value(42) == 42

    def test_float(self):
        assert Neo4jConnector._serialize_value(3.14) == 3.14

    def test_list(self):
        assert Neo4jConnector._serialize_value([1, "a"]) == [1, "a"]

    def test_dict(self):
        assert Neo4jConnector._serialize_value({"k": "v"}) == {"k": "v"}

    def test_datetime(self):
        from datetime import datetime
        dt = datetime(2024, 6, 15, 12, 0, 0)
        assert Neo4jConnector._serialize_value(dt) == "2024-06-15T12:00:00"


class TestHelperInferType:
    def test_boolean(self):
        from datalic_neo4j.connector import _infer_type
        assert _infer_type(True) == "boolean"

    def test_integer(self):
        from datalic_neo4j.connector import _infer_type
        assert _infer_type(42) == "integer"

    def test_float(self):
        from datalic_neo4j.connector import _infer_type
        assert _infer_type(3.14) == "double"

    def test_string(self):
        from datalic_neo4j.connector import _infer_type
        assert _infer_type("hello") == "string"

    def test_list(self):
        from datalic_neo4j.connector import _infer_type
        assert _infer_type([1, 2]) == "array"

    def test_dict(self):
        from datalic_neo4j.connector import _infer_type
        assert _infer_type({"a": 1}) == "object"

    def test_unknown(self):
        from datalic_neo4j.connector import _infer_type
        assert _infer_type(b"bytes") == "unknown"


class TestEntryPoint:
    def test_connector_registered(self):
        from datalic_db_core import ConnectorRegistry
        ConnectorRegistry.reset()
        ConnectorRegistry.register("neo4j", Neo4jConnector)
        assert ConnectorRegistry.is_available("neo4j")
        cls = ConnectorRegistry.get("neo4j")
        assert cls is Neo4jConnector

    def test_create_from_registry(self):
        from datalic_db_core import ConnectorRegistry
        ConnectorRegistry.reset()
        ConnectorRegistry.register("neo4j", Neo4jConnector)
        instance = ConnectorRegistry.create(
            "neo4j", {"uri": "bolt://localhost:7687", "database": "mydb"}
        )
        assert isinstance(instance, Neo4jConnector)
        assert instance._database == "mydb"


class TestListTables:
    """list_tables returns the contract dict shape.

    Neo4j has no logical schema concept — labels are top-level
    identifiers. The cross-driver contract still applies with
    ``schema=None`` and ``fully_qualified=name``.
    """

    def test_returns_contract_dict_shape(self, monkeypatch):
        conn = Neo4jConnector({"uri": "bolt://localhost:7687"})

        async def fake_run_query(cypher, **params):
            assert "db.labels" in cypher
            return [
                {"label": "Person"},
                {"label": "Movie"},
            ]

        monkeypatch.setattr(conn, "_run_query", fake_run_query)
        items = _run(conn.list_tables())
        # Sorted alphabetically; each entry is the cross-driver contract.
        assert items == [
            {"name": "Movie", "schema": None, "fully_qualified": "Movie"},
            {"name": "Person", "schema": None, "fully_qualified": "Person"},
        ]

    def test_empty_database(self, monkeypatch):
        conn = Neo4jConnector({"uri": "bolt://localhost:7687"})

        async def fake_run_query(cypher, **params):
            return []

        monkeypatch.setattr(conn, "_run_query", fake_run_query)
        assert _run(conn.list_tables()) == []

    def test_handles_name_key_fallback(self, monkeypatch):
        """Older Neo4j versions return ``{name: ...}`` instead of ``{label: ...}``."""
        conn = Neo4jConnector({"uri": "bolt://localhost:7687"})

        async def fake_run_query(cypher, **params):
            return [{"name": "User"}, {"name": "Order"}]

        monkeypatch.setattr(conn, "_run_query", fake_run_query)
        items = _run(conn.list_tables())
        assert items == [
            {"name": "Order", "schema": None, "fully_qualified": "Order"},
            {"name": "User", "schema": None, "fully_qualified": "User"},
        ]
