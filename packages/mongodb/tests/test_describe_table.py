"""describe_table emits `_id` as the collection's primary-key column.

The editable grid disabled MongoDB edits with "this object has no primary key"
because describe_table omitted `_id` entirely (`_extract_fields` skips the
ObjectId `_id` as a non-user field) and set no primary_key on any column. Every
Mongo document is keyed by `_id`, so the schema must surface it flagged as the
primary key or the grid can't identify a row to update/delete.
"""

import asyncio

from bson import ObjectId

from datalic_mongodb.connector import MongoDBConnector


class _FakeCursor:
    def __init__(self, docs):
        self._docs = docs

    def limit(self, n):
        self._n = n
        return self

    async def to_list(self, n):
        return self._docs[:n]


class _FakeCollection:
    def __init__(self, docs):
        self._docs = docs

    def find(self, *a, **k):
        return _FakeCursor(self._docs)

    async def estimated_document_count(self):
        return len(self._docs)


class _FakeDB:
    def __init__(self, docs):
        self._docs = docs

    def __getitem__(self, _name):
        return _FakeCollection(self._docs)


class _FakeClient:
    def __init__(self, docs):
        self._docs = docs

    def __getitem__(self, _name):
        return _FakeDB(self._docs)


def _conn(docs):
    c = MongoDBConnector.__new__(MongoDBConnector)
    c._db_name = "testdb"
    c._sample_size = 100
    c._client = _FakeClient(docs)
    return c


def test_describe_table_marks_id_as_primary_key():
    # Sibling modules permanently overwrite the class-level `_db` property; pin a
    # known-good one and restore it so this test is order-independent.
    original = MongoDBConnector.__dict__["_db"]
    MongoDBConnector._db = property(lambda self: self._client[self._db_name])
    try:
        docs = [
            {"_id": ObjectId(), "email": "a@x.com", "name": "A", "isActive": True},
            {"_id": ObjectId(), "email": "b@x.com", "name": "B", "isActive": False},
        ]
        resp = asyncio.run(_conn(docs).describe_table("users"))
        cols = {c.name: c for c in resp.columns}

        assert "_id" in cols, "describe_table must surface the _id column"
        assert cols["_id"].primary_key is True
        assert resp.columns[0].name == "_id"  # emitted first
        # user fields present and not flagged primary
        assert {"email", "name", "isActive"} <= set(cols)
        assert cols["email"].primary_key is False
    finally:
        MongoDBConnector._db = original


def test_describe_table_does_not_duplicate_a_non_objectid_id():
    """A string/int `_id` may land in the sampled fields; we must still emit a
    single primary-key `_id`, not two columns."""
    original = MongoDBConnector.__dict__["_db"]
    MongoDBConnector._db = property(lambda self: self._client[self._db_name])
    try:
        docs = [{"_id": "user-1", "name": "A"}, {"_id": "user-2", "name": "B"}]
        resp = asyncio.run(_conn(docs).describe_table("users"))
        id_cols = [c for c in resp.columns if c.name == "_id"]
        assert len(id_cols) == 1
        assert id_cols[0].primary_key is True
    finally:
        MongoDBConnector._db = original
