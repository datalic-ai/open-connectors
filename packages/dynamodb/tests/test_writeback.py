"""Tests for DynamoDB write-back (stubbed aioboto3 client/resource)."""

from __future__ import annotations

import asyncio
import sys
import types

import pytest


# Inject a fake botocore.exceptions.ClientError so the writeback module imports
if "botocore" not in sys.modules:
    class _ClientError(Exception):
        def __init__(self, response=None, operation_name=None):
            super().__init__(response)
            self.response = response or {}
    mod = types.ModuleType("botocore.exceptions")
    mod.ClientError = _ClientError  # type: ignore[attr-defined]
    bc = types.ModuleType("botocore")
    bc.exceptions = mod  # type: ignore[attr-defined]
    sys.modules["botocore"] = bc
    sys.modules["botocore.exceptions"] = mod


from botocore.exceptions import ClientError  # noqa: E402
from datalic_dynamodb.writeback import DynamoDbWriteMixin, WriteTargetSpec  # noqa: E402


def run(coro):
    return asyncio.run(coro)


class StubWaiter:
    async def wait(self, **kwargs):
        return None


class StubPaginator:
    def __init__(self, items):
        self._items = items

    async def __aiter__(self):
        yield {"Items": self._items}

    def paginate(self, **kwargs):
        return self


class StubClient:
    def __init__(self, existing_tables=None):
        self.calls: list = []
        self.existing = set(existing_tables or [])
        self._items_by_table: dict[str, list] = {}

    async def describe_table(self, TableName):
        self.calls.append(("describe_table", TableName))
        if TableName in self.existing:
            return {"Table": {"TableName": TableName}}
        # Two-arg form so this matches the real botocore ClientError
        # signature (error_response, operation_name) as well as the local
        # fake — botocore may already be imported by another package in a
        # shared environment, in which case the real class is used.
        raise ClientError(
            {"Error": {"Code": "ResourceNotFoundException"}}, "DescribeTable"
        )

    async def create_table(self, **kwargs):
        self.calls.append(("create_table", kwargs["TableName"]))
        self.existing.add(kwargs["TableName"])

    async def delete_table(self, TableName):
        self.calls.append(("delete_table", TableName))
        self.existing.discard(TableName)

    def get_waiter(self, _name):
        return StubWaiter()

    def get_paginator(self, _name):
        # Return a paginator that yields items from _items_by_table based on TableName
        parent = self
        class _P:
            def paginate(self, **kwargs):
                items = parent._items_by_table.get(kwargs.get("TableName"), [])
                class _I:
                    async def __aiter__(self):
                        yield {"Items": items}
                return _I()
        return _P()


class StubBatchWriter:
    def __init__(self, table):
        self.table = table

    async def put_item(self, Item):
        self.table.items.append(Item)

    async def delete_item(self, Key):
        # Mutate in place so the backing dict list reflects the delete
        self.table.items[:] = [
            i for i in self.table.items
            if not all(i.get(k) == v for k, v in Key.items())
        ]

    async def __aenter__(self):
        return self

    async def __aexit__(self, *a):
        pass


class StubTable:
    def __init__(self, name, client):
        self.name = name
        self.client = client
        self.items = client._items_by_table.setdefault(name, [])

    def batch_writer(self):
        return StubBatchWriter(self)


class StubResource:
    def __init__(self, client):
        self._client = client

    async def Table(self, name):
        return StubTable(name, self._client)


class Harness(DynamoDbWriteMixin):
    def __init__(self, existing_tables=None):
        self._client = StubClient(existing_tables)
        self._resource = StubResource(self._client)


class TestDynamoDbWriteBack:
    def test_supports(self):
        assert Harness().supports_write() == {"new", "replace", "in_place"}

    def test_new_create_and_put(self):
        h = Harness()
        target = WriteTargetSpec(
            table="orders",
            columns=(("id", "integer"), ("name", "string")),
            options={"hash_key": "id"},
        )
        res = run(h.write_new(target, [{"id": 1, "name": "A"}]))
        assert res.rows_written == 1
        assert ("create_table", "orders") in h._client.calls
        assert h._client._items_by_table["orders"] == [{"id": 1, "name": "A"}]

    def test_new_existing_fails(self):
        h = Harness(existing_tables=["orders"])
        with pytest.raises(ValueError, match="already exists"):
            run(h.write_new(
                WriteTargetSpec(table="orders", columns=(("id", "integer"),)),
                [{"id": 1}],
            ))

    def test_replace_copies_to_backup(self):
        h = Harness(existing_tables=["orders"])
        # Seed old items
        h._client._items_by_table["orders"] = [{"id": 99, "name": "old"}]
        res = run(h.write_replace(
            WriteTargetSpec(table="orders", columns=(("id", "integer"), ("name", "string"))),
            [{"id": 1, "name": "new"}],
        ))
        assert res.backup is not None
        assert "bak_" in res.backup.identifier
        # Delete-create happened for the target name
        calls_names = [c for c in h._client.calls]
        assert any(c[0] == "delete_table" and c[1] == "orders" for c in calls_names)
        # Backup table got the old item
        assert h._client._items_by_table[res.backup.identifier] == [{"id": 99, "name": "old"}]

    def test_in_place_snapshot_and_rewrite(self):
        h = Harness(existing_tables=["orders"])
        h._client._items_by_table["orders"] = [{"id": 99, "name": "old"}]
        res = run(h.write_in_place(
            WriteTargetSpec(table="orders", columns=(("id", "integer"), ("name", "string"))),
            [{"id": 1, "name": "new"}],
        ))
        assert res.backup.extra.get("mode") == "snapshot"
        # Backup has the old; target has only the new
        assert h._client._items_by_table[res.backup.identifier] == [{"id": 99, "name": "old"}]
        assert h._client._items_by_table["orders"] == [{"id": 1, "name": "new"}]

    def test_in_place_missing_fails(self):
        h = Harness()
        with pytest.raises(ValueError, match="existing target"):
            run(h.write_in_place(
                WriteTargetSpec(table="orders", columns=(("id", "integer"),)),
                [{"id": 1}],
            ))

    def test_requires_columns(self):
        with pytest.raises(ValueError, match="target.columns"):
            run(Harness().write_new(WriteTargetSpec(table="t"), []))

    def test_connector_inherits_mixin(self):
        from datalic_dynamodb import DynamoDBConnector
        assert issubclass(DynamoDBConnector, DynamoDbWriteMixin)
