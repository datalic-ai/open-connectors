"""describe_table surfaces `_id` as the index's primary-key column.

The editable grid disabled Elasticsearch edits with "this object has no primary
key" because describe_table built columns only from the index mapping, which
does not contain the meta `_id`. read_rows already injects `_id` into each row,
so the schema must surface it flagged as the primary key or the grid can't
identify a document to update/delete.
"""

import asyncio

from datalic_elasticsearch.connector import ElasticsearchConnector


def _run(coro):
    return asyncio.new_event_loop().run_until_complete(coro)


class _Indices:
    def __init__(self, props):
        self._props = props

    async def get_mapping(self, index):
        return {index: {"mappings": {"properties": self._props}}}


class _StubClient:
    def __init__(self, props):
        self.indices = _Indices(props)

    async def count(self, index):
        return {"count": 5}


def test_describe_table_marks_id_as_primary_key():
    c = ElasticsearchConnector({"host": "localhost"})
    c._client = _StubClient({"email": {"type": "keyword"}, "name": {"type": "text"}})
    resp = _run(c.describe_table("users"))
    cols = {col.name: col for col in resp.columns}

    assert "_id" in cols, "describe_table must surface the _id column"
    assert cols["_id"].primary_key is True
    assert resp.columns[0].name == "_id"  # emitted first
    assert {"email", "name"} <= set(cols)
    assert cols["email"].primary_key is False


def test_describe_table_does_not_duplicate_a_mapped_id():
    # If a mapping ever declares _id, we still emit exactly one primary _id.
    c = ElasticsearchConnector({"host": "localhost"})
    c._client = _StubClient({"_id": {"type": "keyword"}, "name": {"type": "text"}})
    resp = _run(c.describe_table("users"))
    id_cols = [col for col in resp.columns if col.name == "_id"]
    assert len(id_cols) == 1
    assert id_cols[0].primary_key is True
