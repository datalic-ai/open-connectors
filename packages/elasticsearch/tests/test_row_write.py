"""Elasticsearch SupportsRowWrite — native doc-op build + apply.

Fake AsyncElasticsearch client (no live cluster): preview asserts the
human-readable REST-ish op + bound doc/id per kind; apply asserts the right
client method (update/index/delete) is called with the expected index/id/doc
and returns 1. The "table" is the index; the "pk" is the document _id.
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
from datalic_elasticsearch.connector import ElasticsearchConnector


class _FakeClient:
    """Records calls to update/index/delete and returns a fake ES response."""

    def __init__(self, result="updated"):
        self.result = result
        self.calls = []

    async def update(self, **kwargs):
        self.calls.append(("update", kwargs))
        return {"result": "updated", "_shards": {"successful": 1}}

    async def index(self, **kwargs):
        self.calls.append(("index", kwargs))
        return {"result": "created", "_id": "auto", "_shards": {"successful": 1}}

    async def delete(self, **kwargs):
        self.calls.append(("delete", kwargs))
        return {"result": "deleted", "_shards": {"successful": 1}}


def _connector():
    c = ElasticsearchConnector.__new__(ElasticsearchConnector)
    c._client = _FakeClient()
    return c


def test_connector_satisfies_protocol():
    assert isinstance(_connector(), SupportsRowWrite)


def test_update_preview_shows_update_op_with_bound_doc():
    c = _connector()
    edit = RowEdit(table="orders", kind=ROW_WRITE_UPDATE,
                   pk={"_id": "abc123"}, values={"status": "shipped", "qty": 3})
    pv = asyncio.run(c.preview_row_edit(edit))
    assert pv.sql == 'POST /orders/_update/abc123 {"doc": {...}}'
    assert pv.params == [{"status": "shipped", "qty": 3}]  # bound doc fields
    assert pv.kind == ROW_WRITE_UPDATE
    assert pv.table == "orders"


def test_insert_preview_shows_doc_op():
    c = _connector()
    edit = RowEdit(table="orders", kind=ROW_WRITE_INSERT,
                   values={"status": "new", "qty": 1})
    pv = asyncio.run(c.preview_row_edit(edit))
    assert pv.sql == "POST /orders/_doc {...}"
    assert pv.params == [{"status": "new", "qty": 1}]
    assert pv.kind == ROW_WRITE_INSERT


def test_insert_preview_with_explicit_id_shows_id_in_path():
    c = _connector()
    edit = RowEdit(table="orders", kind=ROW_WRITE_INSERT,
                   values={"_id": "k9", "status": "new"})
    pv = asyncio.run(c.preview_row_edit(edit))
    assert pv.sql == "POST /orders/_doc/k9 {...}"
    assert pv.params == [{"_id": "k9", "status": "new"}]


def test_delete_preview_shows_doc_delete():
    c = _connector()
    edit = RowEdit(table="orders", kind=ROW_WRITE_DELETE, pk={"_id": "abc123"})
    pv = asyncio.run(c.preview_row_edit(edit))
    assert pv.sql == "DELETE /orders/_doc/abc123"
    assert pv.params == ["abc123"]
    assert pv.kind == ROW_WRITE_DELETE


def test_update_without_id_is_refused():
    c = _connector()
    edit = RowEdit(table="orders", kind=ROW_WRITE_UPDATE, values={"status": "x"})
    with pytest.raises(ValueError, match="requires a primary key"):
        asyncio.run(c.preview_row_edit(edit))


def test_delete_without_id_is_refused():
    c = _connector()
    with pytest.raises(ValueError, match="requires a primary key"):
        asyncio.run(c.preview_row_edit(RowEdit(table="orders", kind=ROW_WRITE_DELETE)))


def test_insert_without_values_is_refused():
    c = _connector()
    with pytest.raises(ValueError, match="insert requires"):
        asyncio.run(c.preview_row_edit(RowEdit(table="orders", kind=ROW_WRITE_INSERT)))


def test_update_without_values_is_refused():
    c = _connector()
    edit = RowEdit(table="orders", kind=ROW_WRITE_UPDATE, pk={"_id": "abc123"})
    with pytest.raises(ValueError, match="update requires"):
        asyncio.run(c.preview_row_edit(edit))


def test_unknown_kind_raises():
    c = _connector()
    with pytest.raises(ValueError, match="unknown row-write kind: bogus"):
        asyncio.run(c.preview_row_edit(RowEdit(table="orders", kind="bogus")))


def test_apply_update_calls_client_update_and_returns_one():
    c = _connector()
    edit = RowEdit(table="orders", kind=ROW_WRITE_UPDATE,
                   pk={"_id": "abc123"}, values={"status": "shipped"})
    n = asyncio.run(c.apply_row_edit(edit))
    assert n == 1
    method, kwargs = c._client.calls[0]
    assert method == "update"
    assert kwargs["index"] == "orders"
    assert kwargs["id"] == "abc123"
    assert kwargs["doc"] == {"status": "shipped"}


def test_apply_insert_calls_client_index_and_returns_one():
    c = _connector()
    edit = RowEdit(table="orders", kind=ROW_WRITE_INSERT, values={"status": "new"})
    n = asyncio.run(c.apply_row_edit(edit))
    assert n == 1
    method, kwargs = c._client.calls[0]
    assert method == "index"
    assert kwargs["index"] == "orders"
    assert kwargs["document"] == {"status": "new"}
    assert "id" not in kwargs  # ES auto-generates when no _id supplied


def test_apply_insert_with_id_passes_id_to_client():
    c = _connector()
    edit = RowEdit(table="orders", kind=ROW_WRITE_INSERT,
                   values={"_id": "k9", "status": "new"})
    n = asyncio.run(c.apply_row_edit(edit))
    assert n == 1
    method, kwargs = c._client.calls[0]
    assert method == "index"
    assert kwargs["id"] == "k9"


def test_apply_delete_calls_client_delete_and_returns_one():
    c = _connector()
    edit = RowEdit(table="orders", kind=ROW_WRITE_DELETE, pk={"_id": "abc123"})
    n = asyncio.run(c.apply_row_edit(edit))
    assert n == 1
    method, kwargs = c._client.calls[0]
    assert method == "delete"
    assert kwargs["index"] == "orders"
    assert kwargs["id"] == "abc123"


def test_schema_is_ignored_in_preview_and_apply():
    """An index is its own namespace; the grid may still send a schema. It must
    be ignored, not read as a non-existent attr (the namespace pitfall the SQL
    siblings document). Preview and apply both target the index unchanged.
    """
    c = _connector()
    edit = RowEdit(table="orders", kind=ROW_WRITE_UPDATE, schema=None,
                   pk={"_id": "abc123"}, values={"status": "x"})
    pv = asyncio.run(c.preview_row_edit(edit))
    assert pv.sql == 'POST /orders/_update/abc123 {"doc": {...}}'

    edit2 = RowEdit(table="orders", kind=ROW_WRITE_UPDATE, schema="ignored_ns",
                    pk={"_id": "abc123"}, values={"status": "x"})
    n = asyncio.run(c.apply_row_edit(edit2))
    assert n == 1
    _, kwargs = c._client.calls[0]
    assert kwargs["index"] == "orders"  # schema never qualifies the index
