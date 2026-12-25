"""Tests for the connector-expansion vocabulary: new DatabaseType values,
the vector query language, and the SupportsVectorSearch protocol."""

import pytest

from datalic_db_core.capabilities import FeatureCapability
from datalic_db_core.enums import DATABASE_QUERY_LANGUAGE, DatabaseType, QueryLanguage
from datalic_db_core.interfaces import SupportsVectorSearch
from datalic_db_core.models import DatabaseStats, QueryResponse, SchemaResponse
from datalic_db_core.registry import ConnectorRegistry

NEW_TYPES = {
    "documentdb": DatabaseType.DOCUMENTDB,
    "valkey": DatabaseType.VALKEY,
    "pinecone": DatabaseType.PINECONE,
    "weaviate": DatabaseType.WEAVIATE,
    "qdrant": DatabaseType.QDRANT,
    "milvus": DatabaseType.MILVUS,
    "chroma": DatabaseType.CHROMA,
}

VECTOR_TYPES = [
    DatabaseType.PINECONE,
    DatabaseType.WEAVIATE,
    DatabaseType.QDRANT,
    DatabaseType.MILVUS,
    DatabaseType.CHROMA,
]


class TestNewDatabaseTypes:
    @pytest.mark.parametrize("value,member", sorted(NEW_TYPES.items()))
    def test_round_trip(self, value, member):
        assert DatabaseType(value) is member
        assert member.value == value

    def test_no_pgvector_type(self):
        # pgvector is a capability of POSTGRESQL detected per connection,
        # never its own DatabaseType.
        with pytest.raises(ValueError):
            DatabaseType("pgvector")


class TestQueryLanguageMapping:
    def test_vector_query_round_trip(self):
        assert QueryLanguage("vector_query") is QueryLanguage.VECTOR_QUERY

    @pytest.mark.parametrize("db_type", VECTOR_TYPES)
    def test_vector_stores_map_to_vector_query(self, db_type):
        assert DATABASE_QUERY_LANGUAGE[db_type] is QueryLanguage.VECTOR_QUERY

    def test_documentdb_speaks_mongo(self):
        assert (
            DATABASE_QUERY_LANGUAGE[DatabaseType.DOCUMENTDB]
            is QueryLanguage.AGGREGATION_PIPELINE
        )

    def test_valkey_speaks_redis(self):
        assert DATABASE_QUERY_LANGUAGE[DatabaseType.VALKEY] is QueryLanguage.REDIS_COMMAND


class MockVectorConnector:
    """Implements the base contract plus vector_search."""

    database_type = "mockvector"

    async def connect(self): pass
    async def disconnect(self): pass
    async def test_connection(self): return True
    async def list_tables(self, schema=None): return []
    async def describe_table(self, table, schema=None): return SchemaResponse()
    async def execute(self, query, max_rows=1000, timeout_seconds=None): return QueryResponse()
    async def get_version(self): return "1.0"
    async def get_database_stats(self): return DatabaseStats()
    async def vector_search(self, collection, vector, top_k=10, filter=None):
        return QueryResponse()


class MockPlainConnector:
    """Base contract only — must NOT match the vector protocol."""

    database_type = "mockplain"

    async def connect(self): pass
    async def disconnect(self): pass
    async def test_connection(self): return True
    async def list_tables(self, schema=None): return []
    async def describe_table(self, table, schema=None): return SchemaResponse()
    async def execute(self, query, max_rows=1000, timeout_seconds=None): return QueryResponse()
    async def get_version(self): return "1.0"
    async def get_database_stats(self): return DatabaseStats()


class TestSupportsVectorSearch:
    def test_vector_connector_matches(self):
        assert isinstance(MockVectorConnector(), SupportsVectorSearch)

    def test_plain_connector_does_not_match(self):
        assert not isinstance(MockPlainConnector(), SupportsVectorSearch)

    def test_exported_from_package_root(self):
        import datalic_db_core

        assert datalic_db_core.SupportsVectorSearch is SupportsVectorSearch


class TestVectorCapabilityFlag:
    def test_default_off(self):
        assert FeatureCapability().vector_search is False

    def test_can_be_enabled(self):
        assert FeatureCapability(vector_search=True).vector_search is True


class TestUnknownTypeDispatch:
    def test_registry_create_unknown_still_raises(self):
        # Adding new members must not loosen the unknown-type dispatch:
        # an unregistered type raises, never a silent fallback.
        with pytest.raises(ValueError, match="No connector"):
            ConnectorRegistry.create("not-a-database", {})
