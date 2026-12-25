"""DynamoDB object DDL (SupportsObjectDDL) — table definition as pretty JSON.

DynamoDB has no CREATE language; a table's "DDL" is its describe_table shape
(key schema, attribute definitions, GSIs/LSIs, billing mode, throughput)
rendered as pretty JSON. Only the ``tables`` category carries DDL — GSIs/LSIs/
streams are sub-objects that appear inside that JSON. A non-DDL/unknown
category raises before any client call; a missing table raises ValueError.

DynamoDB also has no cheap server-side name catalog beyond ListTables, so the
connector intentionally does NOT implement SupportsObjectSearch — this module
asserts that absence so a future edit can't silently add a misleading,
expensive scan.
"""
from __future__ import annotations

import asyncio
import json

import pytest

from datalic_db_core import SupportsObjectDDL
from datalic_db_core.objects import SupportsObjectSearch
from datalic_dynamodb.connector import DynamoDBConnector


class _FakeDynamo:
    """Fake DynamoDB client with a canned describe_table.

    ``describe`` is the full DescribeTable response. ``raise_on_describe``
    simulates ResourceNotFoundException (boto3 raises rather than returning
    an empty Table).
    """

    def __init__(self, describe=None, raise_on_describe=None):
        self._describe = describe or {}
        self._raise = raise_on_describe
        self.describe_calls: list[str] = []

    async def describe_table(self, TableName):
        self.describe_calls.append(TableName)
        if self._raise is not None:
            raise self._raise
        return self._describe


def _conn(client):
    c = DynamoDBConnector.__new__(DynamoDBConnector)
    c._client = client

    async def _noop():
        return None

    c.connect = _noop
    return c


def _orders_table_response():
    return {
        "Table": {
            "TableName": "orders",
            "KeySchema": [
                {"AttributeName": "customer_id", "KeyType": "HASH"},
                {"AttributeName": "order_id", "KeyType": "RANGE"},
            ],
            "AttributeDefinitions": [
                {"AttributeName": "customer_id", "AttributeType": "S"},
                {"AttributeName": "order_id", "AttributeType": "S"},
                {"AttributeName": "status", "AttributeType": "S"},
            ],
            "BillingModeSummary": {"BillingMode": "PAY_PER_REQUEST"},
            "GlobalSecondaryIndexes": [
                {
                    "IndexName": "by_status",
                    "KeySchema": [{"AttributeName": "status", "KeyType": "HASH"}],
                    "Projection": {"ProjectionType": "ALL"},
                    # Live-state noise that must NOT leak into the definition.
                    "IndexStatus": "ACTIVE",
                    "ItemCount": 42,
                    "IndexSizeBytes": 1024,
                },
            ],
            # Live-state noise on the table itself.
            "TableStatus": "ACTIVE",
            "ItemCount": 99,
            "TableSizeBytes": 65536,
            "TableArn": "arn:aws:dynamodb:us-east-1:1:table/orders",
        }
    }


def test_connector_satisfies_object_ddl_protocol():
    c = _conn(_FakeDynamo())
    assert isinstance(c, SupportsObjectDDL)


def test_connector_does_not_implement_object_search():
    """DynamoDB has no server-side name catalog beyond ListTables, so search is
    intentionally absent — the UI degrades to client-side tree filtering."""
    c = _conn(_FakeDynamo())
    assert not isinstance(c, SupportsObjectSearch)
    assert not hasattr(c, "search_objects")


def test_non_ddl_category_raises_without_touching_client():
    client = _FakeDynamo()
    c = _conn(client)
    with pytest.raises(ValueError, match="no DDL for object category: gsis"):
        asyncio.run(c.get_object_ddl("by_status", "gsis", namespace="orders"))
    assert client.describe_calls == []  # rejected before any client call


def test_unknown_category_raises_without_touching_client():
    client = _FakeDynamo()
    c = _conn(client)
    with pytest.raises(ValueError, match="no DDL for object category: bogus"):
        asyncio.run(c.get_object_ddl("x", "bogus"))
    assert client.describe_calls == []


def test_table_ddl_renders_key_schema_and_gsi_as_json():
    client = _FakeDynamo(describe=_orders_table_response())
    c = _conn(client)
    ddl = asyncio.run(c.get_object_ddl("orders", "tables"))
    assert client.describe_calls == ["orders"]

    parsed = json.loads(ddl)
    assert parsed["TableName"] == "orders"
    assert parsed["KeySchema"] == [
        {"AttributeName": "customer_id", "KeyType": "HASH"},
        {"AttributeName": "order_id", "KeyType": "RANGE"},
    ]
    assert {"AttributeName": "status", "AttributeType": "S"} in parsed["AttributeDefinitions"]
    assert parsed["BillingMode"] == "PAY_PER_REQUEST"

    gsi = parsed["GlobalSecondaryIndexes"][0]
    assert gsi["IndexName"] == "by_status"
    assert gsi["KeySchema"] == [{"AttributeName": "status", "KeyType": "HASH"}]
    assert gsi["Projection"] == {"ProjectionType": "ALL"}

    # Live-state fields are projected out of the definition.
    assert "TableStatus" not in parsed
    assert "ItemCount" not in parsed
    assert "TableSizeBytes" not in parsed
    assert "TableArn" not in parsed
    assert "IndexStatus" not in gsi
    assert "ItemCount" not in gsi


def test_table_ddl_includes_provisioned_throughput_and_lsi():
    client = _FakeDynamo(describe={
        "Table": {
            "TableName": "carts",
            "KeySchema": [{"AttributeName": "id", "KeyType": "HASH"}],
            "AttributeDefinitions": [{"AttributeName": "id", "AttributeType": "S"}],
            "ProvisionedThroughput": {"ReadCapacityUnits": 5, "WriteCapacityUnits": 3},
            "LocalSecondaryIndexes": [
                {
                    "IndexName": "by_created",
                    "KeySchema": [{"AttributeName": "created_at", "KeyType": "RANGE"}],
                    "Projection": {"ProjectionType": "KEYS_ONLY"},
                },
            ],
        }
    })
    c = _conn(client)
    parsed = json.loads(asyncio.run(c.get_object_ddl("carts", "tables")))
    assert parsed["ProvisionedThroughput"] == {"ReadCapacityUnits": 5, "WriteCapacityUnits": 3}
    assert parsed["LocalSecondaryIndexes"][0]["IndexName"] == "by_created"


def test_missing_table_raises_value_error():
    class _NotFound(Exception):
        pass

    client = _FakeDynamo(raise_on_describe=_NotFound("ResourceNotFoundException"))
    c = _conn(client)
    with pytest.raises(ValueError, match="table not found: gone"):
        asyncio.run(c.get_object_ddl("gone", "tables"))


def test_empty_table_payload_raises_value_error():
    client = _FakeDynamo(describe={})  # no "Table" key
    c = _conn(client)
    with pytest.raises(ValueError, match="table not found: ghost"):
        asyncio.run(c.get_object_ddl("ghost", "tables"))
