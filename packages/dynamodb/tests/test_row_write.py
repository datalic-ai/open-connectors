"""DynamoDB SupportsRowWrite — native single-item op build + apply.

Fake low-level dynamodb client (no live DB): preview asserts the composed
native op string + bound (typed-serialized) params per kind; apply asserts the
right client method runs with the expected Key / UpdateExpression and returns 1.
DynamoDB has no schema namespace, so a ``schema`` on the edit is ignored and the
table name stands alone.
"""

import asyncio

import pytest

from datalic_db_core import (
    ROW_WRITE_DELETE,
    ROW_WRITE_INSERT,
    ROW_WRITE_UPDATE,
    RowEdit,
    SupportsRowWrite,
)
from datalic_dynamodb.connector import DynamoDBConnector


class _FakeClient:
    """Records the kwargs of each native single-item call."""

    def __init__(self):
        self.calls = []

    async def update_item(self, **kwargs):
        self.calls.append(("update_item", kwargs))
        return {"Attributes": {}}

    async def put_item(self, **kwargs):
        self.calls.append(("put_item", kwargs))
        return {}

    async def delete_item(self, **kwargs):
        self.calls.append(("delete_item", kwargs))
        return {}


def _connector():
    c = DynamoDBConnector.__new__(DynamoDBConnector)
    c._client = _FakeClient()
    return c


def test_connector_satisfies_protocol():
    assert isinstance(_connector(), SupportsRowWrite)


def test_update_preview_uses_update_expression_with_aliased_names_and_bound_values():
    c = _connector()
    edit = RowEdit(table="orders", kind=ROW_WRITE_UPDATE,
                   pk={"id": "o1"}, values={"status": "shipped", "qty": 3})
    pv = asyncio.run(c.preview_row_edit(edit))
    assert pv.kind == ROW_WRITE_UPDATE
    assert pv.table == "orders"
    # An UpdateExpression that SETs every value via aliased names/values.
    assert 'UpdateExpression="SET #a0 = :v0, #a1 = :v1"' in pv.sql
    assert "ExpressionAttributeNames" in pv.sql
    assert "ExpressionAttributeValues" in pv.sql
    # Names alias the real columns; values are typed-serialized, not interpolated.
    assert "'#a0': 'status'" in pv.sql and "'#a1': 'qty'" in pv.sql
    assert "{'S': 'shipped'}" in pv.sql and "{'N': '3'}" in pv.sql
    # params hold the plain bound values (SET order).
    assert pv.params == ["shipped", 3]


def test_insert_preview_is_a_putitem_with_the_full_item():
    c = _connector()
    edit = RowEdit(table="orders", kind=ROW_WRITE_INSERT,
                   values={"id": "o9", "status": "new"})
    pv = asyncio.run(c.preview_row_edit(edit))
    assert pv.kind == ROW_WRITE_INSERT
    assert pv.sql.startswith("PutItem(Table=orders, Item=")
    assert "'id': {'S': 'o9'}" in pv.sql and "'status': {'S': 'new'}" in pv.sql
    assert pv.params == ["o9", "new"]


def test_delete_preview_is_a_deleteitem_with_the_key():
    c = _connector()
    edit = RowEdit(table="orders", kind=ROW_WRITE_DELETE, pk={"id": "o1"})
    pv = asyncio.run(c.preview_row_edit(edit))
    assert pv.kind == ROW_WRITE_DELETE
    assert pv.sql == "DeleteItem(Table=orders, Key={'id': {'S': 'o1'}})"
    assert pv.params == ["o1"]


def test_update_without_pk_is_refused():
    c = _connector()
    edit = RowEdit(table="orders", kind=ROW_WRITE_UPDATE, values={"status": "x"})
    with pytest.raises(ValueError, match="requires a primary key"):
        asyncio.run(c.preview_row_edit(edit))


def test_delete_without_pk_is_refused():
    c = _connector()
    with pytest.raises(ValueError, match="requires a primary key"):
        asyncio.run(c.preview_row_edit(RowEdit(table="orders", kind=ROW_WRITE_DELETE)))


def test_insert_without_values_is_refused():
    c = _connector()
    with pytest.raises(ValueError, match="insert requires at least one column value"):
        asyncio.run(c.preview_row_edit(RowEdit(table="orders", kind=ROW_WRITE_INSERT)))


def test_update_without_values_is_refused():
    c = _connector()
    edit = RowEdit(table="orders", kind=ROW_WRITE_UPDATE, pk={"id": "o1"})
    with pytest.raises(ValueError, match="update requires at least one column value"):
        asyncio.run(c.preview_row_edit(edit))


def test_unknown_kind_raises():
    c = _connector()
    with pytest.raises(ValueError, match="unknown row-write kind: bogus"):
        asyncio.run(c.preview_row_edit(RowEdit(table="orders", kind="bogus")))


def test_unknown_kind_raises_before_any_client_call():
    c = _connector()
    with pytest.raises(ValueError, match="unknown row-write kind: bogus"):
        asyncio.run(c.apply_row_edit(RowEdit(table="orders", kind="bogus")))
    assert c._client.calls == []


def test_apply_update_calls_update_item_with_key_and_expression_and_returns_one():
    c = _connector()
    edit = RowEdit(table="orders", kind=ROW_WRITE_UPDATE,
                   pk={"id": "o1"}, values={"status": "shipped"})
    n = asyncio.run(c.apply_row_edit(edit))
    assert n == 1
    method, kwargs = c._client.calls[0]
    assert method == "update_item"
    assert kwargs["TableName"] == "orders"
    assert kwargs["Key"] == {"id": {"S": "o1"}}
    assert kwargs["UpdateExpression"] == "SET #a0 = :v0"
    assert kwargs["ExpressionAttributeNames"] == {"#a0": "status"}
    assert kwargs["ExpressionAttributeValues"] == {":v0": {"S": "shipped"}}


def test_apply_insert_calls_put_item_with_item_and_returns_one():
    c = _connector()
    edit = RowEdit(table="orders", kind=ROW_WRITE_INSERT, values={"id": "o9", "n": 2})
    n = asyncio.run(c.apply_row_edit(edit))
    assert n == 1
    method, kwargs = c._client.calls[0]
    assert method == "put_item"
    assert kwargs["TableName"] == "orders"
    assert kwargs["Item"] == {"id": {"S": "o9"}, "n": {"N": "2"}}


def test_apply_delete_calls_delete_item_with_key_and_returns_one():
    c = _connector()
    edit = RowEdit(table="orders", kind=ROW_WRITE_DELETE, pk={"id": "o1"})
    n = asyncio.run(c.apply_row_edit(edit))
    assert n == 1
    method, kwargs = c._client.calls[0]
    assert method == "delete_item"
    assert kwargs["TableName"] == "orders"
    assert kwargs["Key"] == {"id": {"S": "o1"}}


def test_schema_is_ignored_and_table_stands_alone_in_preview_and_apply():
    # The grid sends schema=None for DynamoDB (no namespace). Even an explicit
    # schema must be ignored — the table name is never qualified, so reading a
    # non-existent connector schema attribute can't happen.
    c = _connector()
    edit = RowEdit(table="orders", kind=ROW_WRITE_INSERT, schema=None,
                   values={"id": "o1"})
    pv = asyncio.run(c.preview_row_edit(edit))
    assert pv.sql == "PutItem(Table=orders, Item={'id': {'S': 'o1'}})"

    n = asyncio.run(c.apply_row_edit(edit))
    assert n == 1
    _method, kwargs = c._client.calls[0]
    assert kwargs["TableName"] == "orders"


def test_bool_value_serializes_to_bool_not_number():
    # A Python bool is an int subclass; the serializer must check bool first
    # (isinstance(True, int) is True) so True becomes {"BOOL": True}, not
    # {"N": "1"}.
    c = _connector()
    edit = RowEdit(table="orders", kind=ROW_WRITE_INSERT,
                   values={"active": True, "count": 1})
    asyncio.run(c.apply_row_edit(edit))
    _method, kwargs = c._client.calls[0]
    assert kwargs["Item"]["active"] == {"BOOL": True}
    assert kwargs["Item"]["count"] == {"N": "1"}
