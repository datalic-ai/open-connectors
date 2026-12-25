"""Unit tests for MongoDB connector (no database connection required)."""

import asyncio
from datetime import datetime
from bson import ObjectId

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
from datalic_mongodb import MongoDBConnector, CAPABILITIES


def _run(coro):
    return asyncio.new_event_loop().run_until_complete(coro)


class _FakeCollections:
    """Stand-in for ``motor`` ``Database`` exposing only the surface
    ``list_tables`` touches: ``.name`` and ``list_collection_names``."""

    def __init__(self, db_name: str, names: list[str]) -> None:
        self.name = db_name
        self._names = names

    async def list_collection_names(self) -> list[str]:
        return list(self._names)


class TestCapabilities:
    def test_explain_enabled(self):
        assert CAPABILITIES.explain is True

    def test_indexes_enabled(self):
        assert CAPABILITIES.indexes is True

    def test_table_stats_enabled(self):
        assert CAPABILITIES.table_stats is True

    def test_database_stats_enabled(self):
        assert CAPABILITIES.database_stats is True

    def test_running_queries_enabled(self):
        assert CAPABILITIES.running_queries is True

    def test_aggregation_enabled(self):
        assert CAPABILITIES.aggregation is True

    def test_sample_enabled(self):
        assert CAPABILITIES.sample is True

    def test_ddl_not_declared(self):
        # MongoDB does not have DDL statements
        assert not getattr(CAPABILITIES, "ddl", False)

    def test_slow_queries_not_declared(self):
        assert not getattr(CAPABILITIES, "slow_queries", False)


class TestProtocolCompliance:
    def test_is_database_connector(self):
        conn = MongoDBConnector({"database": "testdb"})
        assert isinstance(conn, DatabaseConnector)

    def test_supports_explain(self):
        conn = MongoDBConnector({"database": "testdb"})
        assert isinstance(conn, SupportsExplain)

    def test_supports_indexes(self):
        conn = MongoDBConnector({"database": "testdb"})
        assert isinstance(conn, SupportsIndexes)

    def test_supports_table_stats(self):
        conn = MongoDBConnector({"database": "testdb"})
        assert isinstance(conn, SupportsTableStats)

    def test_supports_running_queries(self):
        conn = MongoDBConnector({"database": "testdb"})
        assert isinstance(conn, SupportsRunningQueries)

    def test_supports_sample(self):
        conn = MongoDBConnector({"database": "testdb"})
        assert isinstance(conn, SupportsSample)

    def test_does_not_support_ddl(self):
        conn = MongoDBConnector({"database": "testdb"})
        assert not isinstance(conn, SupportsDDL)

    def test_does_not_support_slow_queries(self):
        conn = MongoDBConnector({"database": "testdb"})
        assert not isinstance(conn, SupportsSlowQueries)


class TestInit:
    def test_database_from_config(self):
        conn = MongoDBConnector({"database": "mydb"})
        assert conn._db_name == "mydb"

    def test_database_default(self):
        conn = MongoDBConnector({})
        assert conn._db_name == "test"

    def test_uri_config(self):
        cfg = {"uri": "mongodb://remotehost:27017/mydb", "database": "mydb"}
        conn = MongoDBConnector(cfg)
        assert conn.config["uri"] == "mongodb://remotehost:27017/mydb"

    def test_sample_size_default(self):
        conn = MongoDBConnector({"database": "test"})
        assert conn._sample_size == 100

    def test_sample_size_custom(self):
        conn = MongoDBConnector({"database": "test", "sample_size": 50})
        assert conn._sample_size == 50

    def test_database_type(self):
        conn = MongoDBConnector({"database": "test"})
        assert conn.database_type == "mongodb"

    def test_config_preserved(self):
        cfg = {"database": "mydb", "host": "remotehost"}
        conn = MongoDBConnector(cfg)
        assert conn.config is cfg

    def test_client_initially_none(self):
        conn = MongoDBConnector({"database": "test"})
        assert conn._client is None


class TestInferType:
    def test_boolean(self):
        from datalic_mongodb.connector import _infer_type
        assert _infer_type(True) == "boolean"
        assert _infer_type(False) == "boolean"

    def test_integer(self):
        from datalic_mongodb.connector import _infer_type
        assert _infer_type(42) == "integer"

    def test_float(self):
        from datalic_mongodb.connector import _infer_type
        assert _infer_type(3.14) == "double"

    def test_string(self):
        from datalic_mongodb.connector import _infer_type
        assert _infer_type("hello") == "string"

    def test_datetime(self):
        from datalic_mongodb.connector import _infer_type
        assert _infer_type(datetime(2024, 1, 1)) == "datetime"

    def test_objectid(self):
        from datalic_mongodb.connector import _infer_type
        assert _infer_type(ObjectId()) == "ObjectId"

    def test_list(self):
        from datalic_mongodb.connector import _infer_type
        assert _infer_type([1, 2, 3]) == "array"

    def test_dict(self):
        from datalic_mongodb.connector import _infer_type
        assert _infer_type({"key": "value"}) == "object"

    def test_unknown(self):
        from datalic_mongodb.connector import _infer_type
        assert _infer_type(b"bytes") == "unknown"


class TestSerializeDoc:
    def test_plain_values(self):
        from datalic_mongodb.connector import _serialize_doc
        doc = {"name": "Alice", "age": 30}
        result = _serialize_doc(doc)
        assert result == {"name": "Alice", "age": 30}

    def test_objectid_converted_to_string(self):
        from datalic_mongodb.connector import _serialize_doc
        oid = ObjectId()
        doc = {"_id": oid, "name": "Alice"}
        result = _serialize_doc(doc)
        assert result["_id"] == str(oid)
        assert result["name"] == "Alice"

    def test_datetime_converted_to_isoformat(self):
        from datalic_mongodb.connector import _serialize_doc
        dt = datetime(2024, 6, 15, 12, 30, 0)
        doc = {"created": dt}
        result = _serialize_doc(doc)
        assert result["created"] == dt.isoformat()

    def test_nested_dict(self):
        from datalic_mongodb.connector import _serialize_doc
        oid = ObjectId()
        doc = {"address": {"city": "NYC", "ref": oid}}
        result = _serialize_doc(doc)
        assert result["address"]["city"] == "NYC"
        assert result["address"]["ref"] == str(oid)

    def test_list_with_objectids(self):
        from datalic_mongodb.connector import _serialize_doc
        oid = ObjectId()
        doc = {"tags": ["a", oid, 42]}
        result = _serialize_doc(doc)
        assert result["tags"][0] == "a"
        assert result["tags"][1] == str(oid)
        assert result["tags"][2] == 42

    def test_empty_doc(self):
        from datalic_mongodb.connector import _serialize_doc
        assert _serialize_doc({}) == {}


class TestListTables:
    """Pin the database-qualified shape returned by ``list_tables``.

    The qualified ``<database>.<collection>`` string is what Mongo
    client APIs accept for cross-db ``$lookup``, aggregation
    pipelines targeting other DBs, and admin commands — agents can
    paste it verbatim into ``exec_mongo``.
    """

    def test_list_tables_returns_database_qualified_dicts(self):
        c = MongoDBConnector({"database": "shop"})
        c._db_name = "shop"
        c._client = {"shop": _FakeCollections("shop", ["orders", "customers"])}
        items = _run(c.list_tables())
        assert items == [
            {"name": "customers", "schema": "shop", "fully_qualified": "shop.customers"},
            {"name": "orders", "schema": "shop", "fully_qualified": "shop.orders"},
        ]

    def test_list_tables_filters_system_collections(self):
        c = MongoDBConnector({"database": "shop"})
        c._db_name = "shop"
        c._client = {
            "shop": _FakeCollections("shop", ["orders", "system.indexes", "system.views"]),
        }
        items = _run(c.list_tables())
        assert [it["name"] for it in items] == ["orders"]

    def test_list_tables_empty_database_returns_empty_list(self):
        c = MongoDBConnector({"database": "shop"})
        c._db_name = "shop"
        c._client = {"shop": _FakeCollections("shop", [])}
        assert _run(c.list_tables()) == []

    def test_list_tables_fully_qualified_is_dotted_unquoted(self):
        """Quoting rule: dotted ``database.collection`` (no quoting —
        Mongo client APIs accept this form for cross-db ``$lookup``,
        aggregation pipelines targeting other DBs, and admin
        commands)."""
        c = MongoDBConnector({"database": "analytics"})
        c._db_name = "analytics"
        c._client = {"analytics": _FakeCollections("analytics", ["events"])}
        items = _run(c.list_tables())
        assert items[0]["fully_qualified"] == "analytics.events"
        assert '"' not in items[0]["fully_qualified"]
        assert "`" not in items[0]["fully_qualified"]


class TestEntryPoint:
    def test_connector_registered(self):
        """Verify entry_points registration works."""
        from datalic_db_core import ConnectorRegistry
        ConnectorRegistry.reset()
        ConnectorRegistry.register("mongodb", MongoDBConnector)
        assert ConnectorRegistry.is_available("mongodb")
        cls = ConnectorRegistry.get("mongodb")
        assert cls is MongoDBConnector

    def test_create_from_registry(self):
        from datalic_db_core import ConnectorRegistry
        ConnectorRegistry.reset()
        ConnectorRegistry.register("mongodb", MongoDBConnector)
        instance = ConnectorRegistry.create("mongodb", {"database": "mydb", "host": "localhost"})
        assert isinstance(instance, MongoDBConnector)
        assert instance.config["database"] == "mydb"


class TestCollectionResolution:
    """The qualified form list_tables advertises must round-trip into
    every collection access.

    Symptom that motivated this: the agent echoed the advertised
    ``demo.tickets`` back into exec_mongo; Motor treated the whole
    string as a literal collection name inside the ``demo`` database,
    so every pipeline ran against an empty collection and reported
    zero documents.
    """

    def _connector(self):
        c = MongoDBConnector({"database": "demo"})
        c._db_name = "demo"
        c._client = {"demo": {"tickets": "TICKETS", "demo.tickets": "LITERAL"}}
        return c

    def test_qualified_name_strips_current_db_prefix(self):
        assert self._connector()._coll("demo.tickets") == "TICKETS"

    def test_bare_name_passes_through(self):
        assert self._connector()._coll("tickets") == "TICKETS"

    def test_other_prefix_is_not_stripped(self):
        c = MongoDBConnector({"database": "demo"})
        c._db_name = "demo"
        c._client = {"demo": {"other.tickets": "DOTTED"}}
        assert c._coll("other.tickets") == "DOTTED"
