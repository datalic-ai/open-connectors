"""``describe_table`` says which key attribute is the partition key and which
is the sort key.

Symptom that motivated this: both key attributes came back as plain
``primary_key=True`` columns in attribute-definition order, so a caller could
not tell which one a Query must pin (the partition key) from the one it may
range over (the sort key), and wrote Queries keyed on the sort key.
"""

from __future__ import annotations

from unittest.mock import AsyncMock, MagicMock

from datalic_dynamodb import DynamoDBConnector


async def test_partition_then_sort_key_with_roles():
    conn = DynamoDBConnector({"region": "us-east-1"})
    client = MagicMock()
    client.describe_table = AsyncMock(return_value={"Table": {
        "AttributeDefinitions": [
            {"AttributeName": "ts", "AttributeType": "N"},
            {"AttributeName": "gsi_pk", "AttributeType": "S"},
            {"AttributeName": "device", "AttributeType": "S"},
        ],
        "KeySchema": [
            {"AttributeName": "device", "KeyType": "HASH"},
            {"AttributeName": "ts", "KeyType": "RANGE"},
        ],
        "ItemCount": 3,
    }})
    client.scan = AsyncMock(return_value={"Items": [{"device": {"S": "a"}, "temp": {"N": "1"}}]})
    conn._client = client

    res = await conn.describe_table("readings")
    by_name = {c.name: c for c in res.columns}
    assert [c.name for c in res.columns][:2] == ["device", "ts"]
    assert by_name["device"].description == "partition key" and by_name["device"].primary_key
    assert by_name["ts"].description == "sort key" and by_name["ts"].primary_key
    assert by_name["gsi_pk"].primary_key is False and by_name["gsi_pk"].description is None
    assert "temp" in by_name


async def test_a_failed_sample_scan_still_returns_the_keys():
    conn = DynamoDBConnector({"region": "us-east-1"})
    client = MagicMock()
    client.describe_table = AsyncMock(return_value={"Table": {
        "AttributeDefinitions": [{"AttributeName": "id", "AttributeType": "S"}],
        "KeySchema": [{"AttributeName": "id", "KeyType": "HASH"}],
    }})
    client.scan = AsyncMock(side_effect=RuntimeError("throttled"))
    conn._client = client
    res = await conn.describe_table("t")
    assert [(c.name, c.description) for c in res.columns] == [("id", "partition key")]
