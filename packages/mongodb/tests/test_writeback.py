"""Tests for MongoDB write-back methods (stubbed motor client)."""

from __future__ import annotations

import asyncio

import pytest

from datalic_mongodb.writeback import MongoWriteMixin, WriteTargetSpec


def run(coro):
    return asyncio.run(coro)


# ─── Stub motor collection / database / client ──────────────────────────────


class StubCursor:
    def __init__(self, result=None):
        self._result = result or []

    async def to_list(self, _length):
        return self._result


class StubCollection:
    def __init__(self, db: "StubDatabase", name: str):
        self._db = db
        self.name = name
        self.inserted: list[dict] = []
        self.deleted = 0
        self.dropped = False
        self.renamed_to: str | None = None
        self.aggregated: list = []

    async def insert_many(self, docs, ordered=False):
        self.inserted.extend(docs)

    async def delete_many(self, _filter):
        self.deleted += 1
        self.inserted.clear()

    async def drop(self):
        self.dropped = True
        self._db._collections.pop(self.name, None)

    async def rename(self, new_name):
        self.renamed_to = new_name
        # Move in parent db
        self._db._collections[new_name] = self
        self._db._collections.pop(self.name, None)
        self.name = new_name

    def aggregate(self, pipeline):
        self.aggregated.append(pipeline)
        # Handle $out by creating target collection with copies of inserted docs
        for stage in pipeline:
            if "$out" in stage:
                target = stage["$out"]
                dest = self._db[target]
                dest.inserted.extend(self.inserted)
        return StubCursor([])


class StubDatabase:
    def __init__(self):
        self._collections: dict[str, StubCollection] = {}
        self.created: list[str] = []

    def __getitem__(self, name: str) -> StubCollection:
        if name not in self._collections:
            self._collections[name] = StubCollection(self, name)
        return self._collections[name]

    async def list_collection_names(self, filter=None):
        names = list(self._collections.keys())
        if filter and "name" in filter:
            names = [n for n in names if n == filter["name"]]
        return names

    async def create_collection(self, name: str):
        self.created.append(name)
        self._collections[name] = StubCollection(self, name)


class StubClient:
    def __init__(self, db: StubDatabase):
        self._db = db

    def __getitem__(self, _name):
        return self._db


class Harness(MongoWriteMixin):
    """Stub connector host for the write mixin.

    The mixin reads ``self._db`` — on the real connector that is a
    ``@property`` returning ``self._client[self._db_name]``. The mixin used
    to carry its own ``_db()`` method, which shadowed the connector's
    property; when commit aa25204 removed the method in favour of the
    property, this harness (which only mimicked the method's inputs) lost
    ``_db`` entirely and every mixin call raised AttributeError. Mirror the
    connector's property here so the harness matches the real contract.
    """

    def __init__(self, db: StubDatabase):
        self._client = StubClient(db)
        self._db_name = "testdb"

    @property
    def _db(self) -> StubDatabase:
        return self._client[self._db_name]


@pytest.fixture
def harness():
    db = StubDatabase()
    return Harness(db), db


class TestMongoWriteBack:
    def test_supports(self, harness):
        h, _ = harness
        assert h.supports_write() == {"new", "replace", "in_place"}

    def test_new_create_and_insert(self, harness):
        h, db = harness
        target = WriteTargetSpec(table="orders")
        result = run(h.write_new(target, [{"id": 1, "name": "A"}, {"id": 2}]))
        assert result.rows_written == 2
        assert result.mode == "new"
        assert "orders" in db.created
        assert db["orders"].inserted == [{"id": 1, "name": "A"}, {"id": 2}]

    def test_new_existing_fails(self, harness):
        h, db = harness
        # Pre-populate collection
        db["orders"]
        with pytest.raises(ValueError, match="already exists"):
            run(h.write_new(WriteTargetSpec(table="orders"), [{"x": 1}]))

    def test_new_projects_columns(self, harness):
        h, db = harness
        target = WriteTargetSpec(
            table="orders", columns=(("id", "integer"),)
        )
        run(h.write_new(target, [{"id": 1, "extra": "drop"}]))
        assert db["orders"].inserted == [{"id": 1}]

    def test_replace_renames_to_backup(self, harness):
        h, db = harness
        existing = db["orders"]
        existing.inserted.append({"old": True})
        result = run(h.write_replace(WriteTargetSpec(table="orders"), [{"new": True}]))
        assert result.backup is not None
        assert "bak_" in result.backup.identifier
        # Original data preserved under bak name
        bak = db[result.backup.identifier]
        assert {"old": True} in bak.inserted
        # New collection has new data
        assert db["orders"].inserted == [{"new": True}]

    def test_replace_without_backup_drops(self, harness):
        h, db = harness
        old = db["orders"]
        result = run(
            h.write_replace(
                WriteTargetSpec(table="orders"), [{"new": True}], backup=False
            )
        )
        assert result.backup is None
        assert old.dropped is True

    def test_in_place_snapshots_and_replaces(self, harness):
        h, db = harness
        existing = db["orders"]
        existing.inserted.append({"old": True})
        result = run(h.write_in_place(WriteTargetSpec(table="orders"), [{"new": 1}]))
        assert result.backup is not None
        assert result.backup.extra.get("mode") == "snapshot"
        # Snapshot contains original doc
        bak = db[result.backup.identifier]
        assert {"old": True} in bak.inserted
        # Target contains only new docs
        assert db["orders"].inserted == [{"new": 1}]
        assert existing.deleted >= 1

    def test_in_place_missing_fails(self, harness):
        h, _ = harness
        with pytest.raises(ValueError, match="existing target"):
            run(h.write_in_place(WriteTargetSpec(table="orders"), [{"x": 1}]))

    def test_requires_collection_name(self, harness):
        h, _ = harness
        with pytest.raises(ValueError, match="target.table"):
            run(h.write_new(WriteTargetSpec(), []))

    def test_connector_inherits_mixin(self):
        from datalic_mongodb import MongoDBConnector

        assert issubclass(MongoDBConnector, MongoWriteMixin)
