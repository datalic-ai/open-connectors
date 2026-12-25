"""Connection access control tests.

Pins the per-dialect destructive surface for connection access control.
"""

from __future__ import annotations

import pytest
from datalic_db_core.read_only import ReadOnlyViolationError

from datalic_mongodb import MongoDBConnector


# ─── enforce_read_only ───────────────────────────────────────────────


class TestPipelineDestructiveStages:
    """Aggregation stages $out and $merge write back to a collection."""

    @pytest.mark.parametrize(
        "stage",
        [
            {"$out": "result_collection"},
            {"$merge": "target"},
            {"$merge": {"into": "target", "on": "_id"}},
        ],
    )
    def test_destructive_stage_blocked(self, stage: dict) -> None:
        c = MongoDBConnector({"database": "test"})
        pipeline = [{"$match": {"x": 1}}, stage]
        with pytest.raises(ReadOnlyViolationError):
            c.enforce_read_only(pipeline)

    def test_pure_read_pipeline_allowed(self) -> None:
        c = MongoDBConnector({"database": "test"})
        c.enforce_read_only([
            {"$match": {"status": "active"}},
            {"$group": {"_id": "$region", "count": {"$sum": 1}}},
            {"$sort": {"count": -1}},
            {"$limit": 10},
        ])  # must not raise


class TestStringQueryDestructiveMethods:
    @pytest.mark.parametrize(
        "query",
        [
            "db.users.deleteMany({})",
            "db.users.deleteOne({_id: 1})",
            "db.users.insertOne({name: 'a'})",
            "db.users.insertMany([])",
            "db.users.updateMany({}, {$set: {x: 1}})",
            "db.users.replaceOne({_id: 1}, {name: 'b'})",
            "db.users.bulkWrite([])",
            "db.users.drop()",
            "db.dropDatabase()",
            "db.users.createIndex({name: 1})",
            "db.users.renameCollection('archived')",
            "db.users.findOneAndDelete({})",
        ],
    )
    def test_method_blocked(self, query: str) -> None:
        c = MongoDBConnector({"database": "test"})
        with pytest.raises(ReadOnlyViolationError):
            c.enforce_read_only(query)

    @pytest.mark.parametrize(
        "query",
        [
            "db.users.find({})",
            "db.users.findOne({_id: 1})",
            "db.users.aggregate([{$match: {}}])",
            "db.users.countDocuments()",
            "db.users.distinct('email')",
            "db.users.estimatedDocumentCount()",
        ],
    )
    def test_read_method_allowed(self, query: str) -> None:
        c = MongoDBConnector({"database": "test"})
        c.enforce_read_only(query)  # must not raise


class TestStringQueryAggregationOutMerge:
    @pytest.mark.parametrize(
        "query",
        [
            "db.users.aggregate([{$match:{}},{$out:'result'}])",
            "db.users.aggregate([{$merge:'target'}])",
        ],
    )
    def test_out_merge_in_string_blocked(self, query: str) -> None:
        c = MongoDBConnector({"database": "test"})
        with pytest.raises(ReadOnlyViolationError):
            c.enforce_read_only(query)


class TestDictQueryMethod:
    def test_destructive_method_dict_blocked(self) -> None:
        c = MongoDBConnector({"database": "test"})
        with pytest.raises(ReadOnlyViolationError):
            c.enforce_read_only({"method": "deleteMany", "args": [{}]})

    def test_read_method_dict_allowed(self) -> None:
        c = MongoDBConnector({"database": "test"})
        c.enforce_read_only({"method": "find", "args": [{}]})

    def test_dict_with_out_top_level_blocked(self) -> None:
        c = MongoDBConnector({"database": "test"})
        with pytest.raises(ReadOnlyViolationError):
            c.enforce_read_only({"$out": "result"})


class TestAdminDDL:
    @pytest.mark.parametrize(
        "query",
        [
            "db.createUser({user: 'a', roles: []})",
            "db.dropUser('a')",
            "db.grantRolesToUser('a', [])",
            "db.createRole({role: 'r', privileges: [], roles: []})",
        ],
    )
    def test_admin_blocked(self, query: str) -> None:
        """Admin DDL always blocked on read-only."""
        c = MongoDBConnector({"database": "test"})
        with pytest.raises(ReadOnlyViolationError):
            c.enforce_read_only(query)
