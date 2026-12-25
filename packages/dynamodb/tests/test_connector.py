"""Unit tests for DynamoDB connector."""

import pytest

from datalic_db_core import (
    DatabaseConnector, SupportsIndexes, SupportsTableStats,
    SupportsSample, SupportsExplain, SupportsDDL,
    SupportsSlowQueries, ConnectorRegistry,
)
from datalic_dynamodb import DynamoDBConnector, CAPABILITIES
from datalic_dynamodb.connector import _deserialize_item, DYNAMODB_TYPE_MAP


class TestCapabilities:
    def test_features(self):
        assert CAPABILITIES.table_stats is True
        assert CAPABILITIES.database_stats is True
        assert CAPABILITIES.indexes is True
        assert CAPABILITIES.sample is True
        assert CAPABILITIES.explain is False
        assert CAPABILITIES.ddl is False
        assert CAPABILITIES.slow_queries is False
        assert CAPABILITIES.write is True  # SupportsRowWrite editable-grid row writes


class TestProtocolCompliance:
    def test_is_database_connector(self):
        c = DynamoDBConnector({"region": "us-east-1"})
        assert isinstance(c, DatabaseConnector)

    def test_supports_indexes(self):
        assert isinstance(DynamoDBConnector({}), SupportsIndexes)

    def test_supports_table_stats(self):
        assert isinstance(DynamoDBConnector({}), SupportsTableStats)

    def test_supports_sample(self):
        assert isinstance(DynamoDBConnector({}), SupportsSample)

    def test_no_explain(self):
        assert not isinstance(DynamoDBConnector({}), SupportsExplain)

    def test_no_ddl(self):
        assert not isinstance(DynamoDBConnector({}), SupportsDDL)

    def test_no_slow_queries(self):
        assert not isinstance(DynamoDBConnector({}), SupportsSlowQueries)


class TestInit:
    def test_region_default(self):
        c = DynamoDBConnector({})
        assert c._region == "us-east-1"

    def test_region_custom(self):
        c = DynamoDBConnector({"region": "eu-west-1"})
        assert c._region == "eu-west-1"

    def test_database_type(self):
        assert DynamoDBConnector({}).database_type == "dynamodb"

    def test_client_none(self):
        assert DynamoDBConnector({})._client is None


class TestDeserializeItem:
    def test_string(self):
        assert _deserialize_item({"name": {"S": "Alice"}}) == {"name": "Alice"}

    def test_number_int(self):
        assert _deserialize_item({"age": {"N": "25"}}) == {"age": 25}

    def test_number_float(self):
        assert _deserialize_item({"price": {"N": "19.99"}}) == {"price": 19.99}

    def test_boolean(self):
        assert _deserialize_item({"active": {"BOOL": True}}) == {"active": True}

    def test_null(self):
        assert _deserialize_item({"deleted": {"NULL": True}}) == {"deleted": None}

    def test_string_set(self):
        result = _deserialize_item({"tags": {"SS": ["a", "b"]}})
        assert set(result["tags"]) == {"a", "b"}

    def test_map(self):
        result = _deserialize_item({"addr": {"M": {"city": {"S": "NYC"}}}})
        assert result["addr"] == {"city": "NYC"}

    def test_empty(self):
        assert _deserialize_item({}) == {}


class TestTypeMap:
    def test_known_types(self):
        assert DYNAMODB_TYPE_MAP["S"] == "string"
        assert DYNAMODB_TYPE_MAP["N"] == "number"
        assert DYNAMODB_TYPE_MAP["BOOL"] == "boolean"
        assert DYNAMODB_TYPE_MAP["M"] == "json"
        assert DYNAMODB_TYPE_MAP["L"] == "array"


class _FakeAioBotoClient:
    """Minimal stub for the aioboto3 DynamoDB client used by list_tables."""

    def __init__(self, pages: list[dict]):
        self._pages = list(pages)
        self.calls: list[dict] = []

    async def list_tables(self, **kwargs):
        self.calls.append(kwargs)
        return self._pages.pop(0)


class TestListTables:
    @pytest.mark.asyncio
    async def test_returns_contract_dict_shape(self):
        """list_tables returns [{name, schema, fully_qualified}] per the
        cross-driver contract; DynamoDB has no logical schema so
        schema is None and fully_qualified equals name."""
        c = DynamoDBConnector({"region": "us-east-1"})
        c._client = _FakeAioBotoClient([
            {"TableNames": ["orders", "customers"]},
        ])
        result = await c.list_tables()
        assert result == [
            {"name": "customers", "schema": None, "fully_qualified": "customers"},
            {"name": "orders", "schema": None, "fully_qualified": "orders"},
        ]

    @pytest.mark.asyncio
    async def test_paginates_and_sorts(self):
        """Names from each page are gathered until LastEvaluatedTableName
        clears, then sorted before being wrapped in the contract dict."""
        c = DynamoDBConnector({"region": "us-east-1"})
        c._client = _FakeAioBotoClient([
            {"TableNames": ["zebra", "alpha"],
             "LastEvaluatedTableName": "zebra"},
            {"TableNames": ["mango"]},
        ])
        result = await c.list_tables()
        assert [r["name"] for r in result] == ["alpha", "mango", "zebra"]
        assert all(r["schema"] is None for r in result)
        assert all(r["fully_qualified"] == r["name"] for r in result)

    @pytest.mark.asyncio
    async def test_empty_table_list(self):
        c = DynamoDBConnector({"region": "us-east-1"})
        c._client = _FakeAioBotoClient([{"TableNames": []}])
        assert await c.list_tables() == []


class TestEntryPoint:
    def test_register(self):
        ConnectorRegistry.reset()
        ConnectorRegistry.register("dynamodb", DynamoDBConnector)
        assert ConnectorRegistry.is_available("dynamodb")

    def test_create(self):
        ConnectorRegistry.reset()
        ConnectorRegistry.register("dynamodb", DynamoDBConnector)
        c = ConnectorRegistry.create("dynamodb", {"region": "us-east-1"})
        assert isinstance(c, DynamoDBConnector)
