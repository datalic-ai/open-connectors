"""DynamoDB object catalog (SupportsObjectList) — tables, GSIs, LSIs, streams.

DynamoDB has no relational schema/views/functions; its real taxonomy is tables
plus the per-table sub-objects (global/local secondary indexes and the change
stream). GSIs/LSIs/streams require the owning table as the namespace — there is
no account-wide index list — so listing them without a namespace raises.
"""
from __future__ import annotations

import asyncio

import pytest

from datalic_db_core.objects import SupportsObjectList
from datalic_dynamodb.connector import DynamoDBConnector


class _FakeDynamo:
    """Fake DynamoDB client: paginated list_tables + canned describe_table."""

    def __init__(self, table_pages=None, describe=None):
        # table_pages: list of (names, last_key) tuples to feed list_tables.
        self._table_pages = list(table_pages or [])
        self._ti = 0
        self._describe = describe or {}
        self.list_tables_calls: list[dict] = []
        self.describe_calls: list[str] = []

    async def list_tables(self, **kw):
        self.list_tables_calls.append(kw)
        if self._ti < len(self._table_pages):
            names, last = self._table_pages[self._ti]
        else:
            names, last = [], None
        self._ti += 1
        out = {"TableNames": names}
        if last:
            out["LastEvaluatedTableName"] = last
        return out

    async def describe_table(self, TableName):
        self.describe_calls.append(TableName)
        return self._describe


def _conn(client):
    c = DynamoDBConnector.__new__(DynamoDBConnector)
    c._client = client

    async def _noop():
        return None

    c.connect = _noop
    return c


def test_connector_satisfies_object_list_protocol():
    c = _conn(_FakeDynamo())
    assert isinstance(c, SupportsObjectList)


def test_category_keys_are_tables_gsis_lsis_streams():
    c = _conn(_FakeDynamo())
    cats = asyncio.run(c.list_object_categories())
    assert [cat.key for cat in cats] == ["tables", "gsis", "lsis", "streams"]


def test_unknown_category_raises():
    c = _conn(_FakeDynamo())
    with pytest.raises(ValueError, match="unknown object category: bogus"):
        asyncio.run(c.list_objects("bogus"))


def test_tables_list_via_list_tables_paginated_and_sorted():
    client = _FakeDynamo(table_pages=[(["orders", "carts"], "carts"), (["users"], None)])
    c = _conn(client)
    objs = asyncio.run(c.list_objects("tables"))
    assert [o.name for o in objs] == ["carts", "orders", "users"]
    assert all(o.category == "tables" and o.native_type == "TABLE" for o in objs)
    # Second page followed via ExclusiveStartTableName.
    assert len(client.list_tables_calls) == 2
    assert client.list_tables_calls[1]["ExclusiveStartTableName"] == "carts"


def test_gsis_read_describe_table_for_the_namespace():
    client = _FakeDynamo(describe={
        "Table": {
            "GlobalSecondaryIndexes": [
                {"IndexName": "by_status",
                 "KeySchema": [{"AttributeName": "status", "KeyType": "HASH"}]},
            ],
        },
    })
    c = _conn(client)
    objs = asyncio.run(c.list_objects("gsis", namespace="orders"))
    assert client.describe_calls == ["orders"]
    assert [o.name for o in objs] == ["by_status"]
    assert objs[0].category == "gsis"
    assert objs[0].namespace == "orders"
    assert objs[0].native_type == "GSI"
    assert objs[0].meta["key_schema"] == [{"name": "status", "type": "HASH"}]


def test_gsis_without_namespace_raises_about_needing_a_table():
    c = _conn(_FakeDynamo())
    with pytest.raises(ValueError, match="gsis require a table namespace"):
        asyncio.run(c.list_objects("gsis"))


def test_lsis_read_describe_table_local_secondary_indexes():
    client = _FakeDynamo(describe={
        "Table": {
            "LocalSecondaryIndexes": [
                {"IndexName": "by_created",
                 "KeySchema": [{"AttributeName": "created_at", "KeyType": "RANGE"}]},
            ],
        },
    })
    c = _conn(client)
    objs = asyncio.run(c.list_objects("lsis", namespace="orders"))
    assert client.describe_calls == ["orders"]
    assert [o.name for o in objs] == ["by_created"]
    assert objs[0].native_type == "LSI"


def test_lsis_without_namespace_raises():
    c = _conn(_FakeDynamo())
    with pytest.raises(ValueError, match="lsis require a table namespace"):
        asyncio.run(c.list_objects("lsis"))


def test_streams_emit_one_object_when_enabled():
    client = _FakeDynamo(describe={
        "Table": {
            "StreamSpecification": {"StreamEnabled": True, "StreamViewType": "NEW_IMAGE"},
            "LatestStreamArn": "arn:aws:dynamodb:...:stream/2026",
        },
    })
    c = _conn(client)
    objs = asyncio.run(c.list_objects("streams", namespace="orders"))
    assert len(objs) == 1
    assert objs[0].category == "streams"
    assert objs[0].native_type == "STREAM"
    assert objs[0].namespace == "orders"
    assert objs[0].meta["arn"] == "arn:aws:dynamodb:...:stream/2026"
    assert objs[0].meta["view_type"] == "NEW_IMAGE"


def test_streams_empty_when_disabled():
    client = _FakeDynamo(describe={"Table": {"StreamSpecification": {"StreamEnabled": False}}})
    c = _conn(client)
    assert asyncio.run(c.list_objects("streams", namespace="orders")) == []


def test_streams_without_namespace_raises():
    c = _conn(_FakeDynamo())
    with pytest.raises(ValueError, match="streams require a table namespace"):
        asyncio.run(c.list_objects("streams"))
