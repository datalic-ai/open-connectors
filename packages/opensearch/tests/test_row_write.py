"""OpenSearch SupportsRowWrite — native document-op build + apply.

Fake AsyncOpenSearch client (no live cluster): preview asserts the
human-readable native op string + bound body params per kind; apply asserts
the right client method runs with the expected index / id / body and returns 1.
A "table" is an index, the pk is the document ``_id``, and there is no schema
namespace — an edit's ``schema`` is ignored.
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
from datalic_opensearch.connector import OpenSearchConnector


class _FakeClient:
    """Records the kwargs of each async document op and returns a fake response."""

    def __init__(self):
        self.calls = []

    async def update(self, **kwargs):
        self.calls.append(("update", kwargs))
        return {"result": "updated", "_id": kwargs.get("id")}

    async def index(self, **kwargs):
        self.calls.append(("index", kwargs))
        return {"result": "created", "_id": kwargs.get("id") or "auto"}

    async def delete(self, **kwargs):
        self.calls.append(("delete", kwargs))
        return {"result": "deleted", "_id": kwargs.get("id")}


def _connector():
    c = OpenSearchConnector.__new__(OpenSearchConnector)
    c._client = _FakeClient()
    return c


def test_connector_satisfies_protocol():
    assert isinstance(_connector(), SupportsRowWrite)


def test_update_preview_shows_update_op_with_bound_doc_params():
    c = _connector()
    edit = RowEdit(table="orders", kind=ROW_WRITE_UPDATE,
                   pk={"_id": "abc"}, values={"status": "shipped", "qty": 3})
    pv = asyncio.run(c.preview_row_edit(edit))
    assert pv.sql == 'POST /orders/_update/abc {"doc": {"status": "shipped", "qty": 3}}'
    assert pv.params == ["shipped", 3]
    assert pv.kind == ROW_WRITE_UPDATE
    assert pv.table == "orders"


def test_insert_preview_shows_index_op():
    c = _connector()
    edit = RowEdit(table="orders", kind=ROW_WRITE_INSERT, values={"id": 9, "status": "new"})
    pv = asyncio.run(c.preview_row_edit(edit))
    assert pv.sql == 'POST /orders/_doc {"id": 9, "status": "new"}'
    assert pv.params == [9, "new"]


def test_insert_preview_with_explicit_id():
    c = _connector()
    edit = RowEdit(table="orders", kind=ROW_WRITE_INSERT, pk={"_id": "k1"}, values={"status": "new"})
    pv = asyncio.run(c.preview_row_edit(edit))
    assert pv.sql == 'POST /orders/_doc/k1 {"status": "new"}'


def test_delete_preview_shows_doc_delete():
    c = _connector()
    edit = RowEdit(table="orders", kind=ROW_WRITE_DELETE, pk={"_id": "abc"})
    pv = asyncio.run(c.preview_row_edit(edit))
    assert pv.sql == "DELETE /orders/_doc/abc"
    assert pv.params == ["abc"]


def test_update_without_id_is_refused():
    c = _connector()
    edit = RowEdit(table="orders", kind=ROW_WRITE_UPDATE, values={"status": "x"})
    with pytest.raises(ValueError, match="requires a document _id"):
        asyncio.run(c.preview_row_edit(edit))


def test_update_with_empty_id_is_refused():
    c = _connector()
    edit = RowEdit(table="orders", kind=ROW_WRITE_UPDATE, pk={"_id": ""}, values={"status": "x"})
    with pytest.raises(ValueError, match="requires a document _id"):
        asyncio.run(c.preview_row_edit(edit))


def test_delete_without_id_is_refused():
    c = _connector()
    with pytest.raises(ValueError, match="requires a document _id"):
        asyncio.run(c.preview_row_edit(RowEdit(table="orders", kind=ROW_WRITE_DELETE)))


def test_insert_empty_values_is_refused():
    c = _connector()
    with pytest.raises(ValueError, match="insert requires at least one"):
        asyncio.run(c.preview_row_edit(RowEdit(table="orders", kind=ROW_WRITE_INSERT)))


def test_update_empty_values_is_refused():
    c = _connector()
    with pytest.raises(ValueError, match="update requires at least one"):
        asyncio.run(c.preview_row_edit(
            RowEdit(table="orders", kind=ROW_WRITE_UPDATE, pk={"_id": "a"})))


def test_unknown_kind_raises():
    c = _connector()
    with pytest.raises(ValueError, match="unknown row-write kind: bogus"):
        asyncio.run(c.preview_row_edit(RowEdit(table="orders", kind="bogus")))


def test_unknown_kind_raises_before_other_validation():
    """Unknown kind must raise first, even when the index name is also invalid."""
    c = _connector()
    with pytest.raises(ValueError, match="unknown row-write kind"):
        asyncio.run(c.preview_row_edit(RowEdit(table='bad"name', kind="bogus")))


def test_apply_update_calls_client_update_and_returns_one():
    c = _connector()
    edit = RowEdit(table="orders", kind=ROW_WRITE_UPDATE, pk={"_id": "abc"},
                   values={"status": "shipped"})
    n = asyncio.run(c.apply_row_edit(edit))
    assert n == 1
    op, kwargs = c._client.calls[0]
    assert op == "update"
    assert kwargs == {"index": "orders", "id": "abc", "body": {"doc": {"status": "shipped"}}}


def test_apply_insert_calls_client_index_and_returns_one():
    c = _connector()
    edit = RowEdit(table="orders", kind=ROW_WRITE_INSERT, values={"id": 9})
    n = asyncio.run(c.apply_row_edit(edit))
    assert n == 1
    op, kwargs = c._client.calls[0]
    assert op == "index"
    assert kwargs == {"index": "orders", "body": {"id": 9}}


def test_apply_insert_with_explicit_id():
    c = _connector()
    edit = RowEdit(table="orders", kind=ROW_WRITE_INSERT, pk={"_id": "k1"}, values={"id": 9})
    asyncio.run(c.apply_row_edit(edit))
    op, kwargs = c._client.calls[0]
    assert op == "index"
    assert kwargs == {"index": "orders", "body": {"id": 9}, "id": "k1"}


def test_apply_delete_calls_client_delete_and_returns_one():
    c = _connector()
    edit = RowEdit(table="orders", kind=ROW_WRITE_DELETE, pk={"_id": "abc"})
    n = asyncio.run(c.apply_row_edit(edit))
    assert n == 1
    op, kwargs = c._client.calls[0]
    assert op == "delete"
    assert kwargs == {"index": "orders", "id": "abc"}


def test_schema_is_ignored_through_preview_and_apply():
    """OpenSearch indices are flat — an edit's schema is ignored, not read off
    a non-existent self._schema attr (which would 500 on commit)."""
    c = _connector()
    edit = RowEdit(table="orders", kind=ROW_WRITE_UPDATE, schema=None,
                   pk={"_id": "abc"}, values={"status": "x"})
    pv = asyncio.run(c.preview_row_edit(edit))
    assert pv.sql == 'POST /orders/_update/abc {"doc": {"status": "x"}}'
    n = asyncio.run(c.apply_row_edit(edit))
    assert n == 1
    assert c._client.calls[0][1]["index"] == "orders"
