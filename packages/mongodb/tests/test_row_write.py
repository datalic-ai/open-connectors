"""MongoDB SupportsRowWrite — native single-doc op build + apply.

MongoDB has no SQL: the preview's ``sql`` field carries a human-readable native
op string (``db.<collection>.updateOne(...)``) and ``params`` the bound values.
A fake motor client (no live DB) records the filter/update each native method
receives so apply can be asserted. Guards: an update/delete with an empty pk is
refused (never an unfiltered updateMany/deleteMany), an unknown kind raises.
"""

import asyncio

from bson import ObjectId

from datalic_db_core import (
    ROW_WRITE_DELETE,
    ROW_WRITE_INSERT,
    ROW_WRITE_UPDATE,
    RowEdit,
    SupportsRowWrite,
)
from datalic_mongodb.connector import MongoDBConnector

import pytest


class _Result:
    def __init__(self, *, modified_count=0, inserted_id=None, deleted_count=0):
        self.modified_count = modified_count
        self.inserted_id = inserted_id
        self.deleted_count = deleted_count


class _FakeCollection:
    def __init__(self, cap: dict):
        self.cap = cap

    async def update_one(self, filt, update):
        self.cap["update_one"] = (filt, update)
        return _Result(modified_count=1)

    async def insert_one(self, doc):
        self.cap["insert_one"] = doc
        return _Result(inserted_id=ObjectId())

    async def delete_one(self, filt):
        self.cap["delete_one"] = filt
        return _Result(deleted_count=1)


class _FakeDB:
    def __init__(self, cap: dict, name: str):
        self.cap = cap
        self.name = name

    def __getitem__(self, coll):
        self.cap["collection"] = coll
        return _FakeCollection(self.cap)


class _FakeClient:
    def __init__(self, cap: dict):
        self.cap = cap

    def __getitem__(self, db_name):
        self.cap["db_name"] = db_name
        return _FakeDB(self.cap, db_name)


def _connector(db_name="appdb"):
    c = MongoDBConnector.__new__(MongoDBConnector)
    c._db_name = db_name
    c.cap = {}
    c._client = _FakeClient(c.cap)
    return c


def test_connector_satisfies_protocol():
    assert isinstance(_connector(), SupportsRowWrite)


def test_update_preview_shows_native_updateone_with_set():
    c = _connector()
    edit = RowEdit(table="orders", kind=ROW_WRITE_UPDATE,
                   pk={"_id": "abc"}, values={"status": "shipped", "qty": 3})
    pv = asyncio.run(c.preview_row_edit(edit))
    assert "db.orders.updateOne(" in pv.sql
    assert '"$set"' in pv.sql
    assert '"status"' in pv.sql
    # Filter values first, then $set values.
    assert pv.params == ["abc", "shipped", 3]
    assert pv.kind == ROW_WRITE_UPDATE
    assert pv.table == "orders"


def test_insert_preview_shows_native_insertone():
    c = _connector()
    edit = RowEdit(table="orders", kind=ROW_WRITE_INSERT, values={"id": 9, "status": "new"})
    pv = asyncio.run(c.preview_row_edit(edit))
    assert pv.sql.startswith("db.orders.insertOne(")
    assert pv.params == [9, "new"]
    assert pv.kind == ROW_WRITE_INSERT


def test_delete_preview_shows_native_deleteone():
    c = _connector()
    edit = RowEdit(table="orders", kind=ROW_WRITE_DELETE, pk={"_id": "abc"})
    pv = asyncio.run(c.preview_row_edit(edit))
    assert pv.sql.startswith("db.orders.deleteOne(")
    assert pv.params == ["abc"]
    assert pv.kind == ROW_WRITE_DELETE


def test_update_without_pk_is_refused():
    c = _connector()
    edit = RowEdit(table="orders", kind=ROW_WRITE_UPDATE, values={"status": "x"})
    with pytest.raises(ValueError, match="requires a primary key"):
        asyncio.run(c.preview_row_edit(edit))


def test_delete_without_pk_is_refused():
    c = _connector()
    with pytest.raises(ValueError, match="requires a primary key"):
        asyncio.run(c.preview_row_edit(RowEdit(table="orders", kind=ROW_WRITE_DELETE)))


def test_update_without_values_is_refused():
    c = _connector()
    edit = RowEdit(table="orders", kind=ROW_WRITE_UPDATE, pk={"_id": "abc"})
    with pytest.raises(ValueError, match="at least one field value"):
        asyncio.run(c.preview_row_edit(edit))


def test_insert_without_values_is_refused():
    c = _connector()
    with pytest.raises(ValueError, match="at least one field value"):
        asyncio.run(c.preview_row_edit(RowEdit(table="orders", kind=ROW_WRITE_INSERT)))


def test_unknown_kind_raises():
    c = _connector()
    with pytest.raises(ValueError, match="unknown row-write kind: bogus"):
        asyncio.run(c.preview_row_edit(RowEdit(table="orders", kind="bogus")))


def test_apply_update_calls_update_one_and_returns_modified_count():
    c = _connector()
    edit = RowEdit(table="orders", kind=ROW_WRITE_UPDATE,
                   pk={"status": "old"}, values={"status": "shipped"})
    n = asyncio.run(c.apply_row_edit(edit))
    assert n == 1
    filt, update = c.cap["update_one"]
    assert filt == {"status": "old"}
    assert update == {"$set": {"status": "shipped"}}


def test_apply_insert_calls_insert_one_and_returns_one():
    c = _connector()
    edit = RowEdit(table="orders", kind=ROW_WRITE_INSERT, values={"status": "new"})
    n = asyncio.run(c.apply_row_edit(edit))
    assert n == 1
    assert c.cap["insert_one"] == {"status": "new"}


def test_apply_delete_calls_delete_one_and_returns_deleted_count():
    c = _connector()
    edit = RowEdit(table="orders", kind=ROW_WRITE_DELETE, pk={"status": "old"})
    n = asyncio.run(c.apply_row_edit(edit))
    assert n == 1
    assert c.cap["delete_one"] == {"status": "old"}


def test_apply_coerces_string_id_to_objectid_in_filter():
    c = _connector()
    oid = ObjectId()
    edit = RowEdit(table="orders", kind=ROW_WRITE_DELETE, pk={"_id": str(oid)})
    asyncio.run(c.apply_row_edit(edit))
    filt = c.cap["delete_one"]
    assert filt["_id"] == oid
    assert isinstance(filt["_id"], ObjectId)


def test_schema_none_resolves_to_connected_database_through_preview_and_apply():
    c = _connector(db_name="appdb")
    edit = RowEdit(table="orders", kind=ROW_WRITE_UPDATE, schema=None,
                   pk={"_id": "k"}, values={"status": "x"})
    pv = asyncio.run(c.preview_row_edit(edit))
    assert "db.orders.updateOne(" in pv.sql
    asyncio.run(c.apply_row_edit(edit))
    # No schema given → resolved against the connected database.
    assert c.cap["db_name"] == "appdb"


def test_schema_given_targets_that_database():
    c = _connector(db_name="appdb")
    edit = RowEdit(table="orders", kind=ROW_WRITE_DELETE, schema="otherdb", pk={"_id": "k"})
    asyncio.run(c.apply_row_edit(edit))
    assert c.cap["db_name"] == "otherdb"
