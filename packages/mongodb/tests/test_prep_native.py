"""Tests for MongoPrepNativeMixin.

MongoDB-specific:
  - Native script is a JSON-encoded aggregation pipeline (list of
    $-stage dicts). The walker lives in this repo.
  - v1 supports read-only aggregation pipelines only. DML and
    schema-validator install are tracked as v2 follow-ups.
  - Target collection is passed via ``language`` field shaped as
    ``"mongo_pipeline:<collection>"``.

Refs:
  Companion: datalic-ai/datalic-postgresql#5 (parallel SQL wiring)
             datalic-ai/datalic-db-core#42 (driver fan-out tracking)
  Tracking: P2
"""

from __future__ import annotations

import asyncio
import json
from typing import Any, List, Optional

import pytest

from datalic_mongodb import MongoDBConnector
from datalic_mongodb.prep_native import (
    MongoPrepNativeMixin,
    NativeScriptError,
    validate_pipeline,
)


def _run(coro):
    return asyncio.new_event_loop().run_until_complete(coro)


# ---------------------------------------------------------------------
# Stub motor — minimal AsyncIOMotorClient / Collection shape
# ---------------------------------------------------------------------


class _StubAggregateCursor:
    """Async iterator over a list of docs. Mimics motor cursor."""

    def __init__(self, docs: List[Any]):
        self._docs = list(docs)
        self._i = 0

    def __aiter__(self):
        return self

    async def __anext__(self):
        if self._i >= len(self._docs):
            raise StopAsyncIteration
        doc = self._docs[self._i]
        self._i += 1
        return doc


class _StubCollection:
    def __init__(self, *, aggregate_responses: Optional[List[List[Any]]] = None):
        self._responses = list(aggregate_responses or [])
        self.aggregate_calls: List[List[Any]] = []

    def aggregate(self, pipeline):
        self.aggregate_calls.append(pipeline)
        if self._responses:
            return _StubAggregateCursor(self._responses.pop(0))
        return _StubAggregateCursor([])


class _StubDB:
    def __init__(self, collections):
        self._collections = collections

    def __getitem__(self, name):
        return self._collections.setdefault(name, _StubCollection())


class _StubClient:
    """Mimics the AsyncIOMotorClient[<dbname>] subscript so the
    connector's ``self._db`` property (`self._client[self._db_name]`)
    returns our stubbed _StubDB."""

    def __init__(self, db):
        self._db = db

    def __getitem__(self, db_name):
        return self._db


def _make_connector(
    *,
    collection_responses: Optional[dict] = None,
) -> MongoDBConnector:
    c = MongoDBConnector({"database": "test"})
    collections = {}
    for name, responses in (collection_responses or {}).items():
        collections[name] = _StubCollection(aggregate_responses=responses)
    db = _StubDB(collections)
    c._client = _StubClient(db)
    return c


def _get_collection(c: MongoDBConnector, name: str) -> "_StubCollection":
    """Helper for assertions — read the stub collection back through
    the connector's _db property (same path the production code uses)."""
    return c._db[name]


# ---------------------------------------------------------------------
# Mixin composition + Protocol fields
# ---------------------------------------------------------------------


def test_connector_composes_prep_native_mixin():
    assert issubclass(MongoDBConnector, MongoPrepNativeMixin)


def test_protocol_fields_set():
    c = MongoDBConnector({"database": "test"})
    assert c.script_language == "mongo_pipeline"
    assert c.supports_native_script is True


def test_methods_defined_on_connector():
    c = MongoDBConnector({"database": "test"})
    assert hasattr(c, "preview_native_script")
    assert hasattr(c, "apply_native_script")
    assert hasattr(c, "install_schema_validators")


# ---------------------------------------------------------------------
# validate_pipeline — pure walker tests
# ---------------------------------------------------------------------


def test_validate_pipeline_accepts_simple_match():
    script = json.dumps([{"$match": {"status": None}}])
    v = validate_pipeline(script, collection="orders")
    assert v.statement_type == "AGGREGATE"
    assert v.target_tables == ["orders"]
    assert v.has_filter is True


def test_validate_pipeline_accepts_full_pipeline():
    script = json.dumps([
        {"$match": {"status": None}},
        {"$project": {"_id": 0, "id": 1}},
        {"$sort": {"id": 1}},
        {"$limit": 100},
    ])
    v = validate_pipeline(script, collection="orders")
    assert v.has_filter is True


def test_validate_pipeline_no_match_has_filter_false():
    script = json.dumps([{"$count": "total"}])
    v = validate_pipeline(script, collection="orders")
    assert v.has_filter is False


@pytest.mark.parametrize(
    "stage_key",
    ["$out", "$merge", "$function", "$where", "$accumulator", "$jsonSchema"],
)
def test_validate_pipeline_rejects_forbidden_stages(stage_key: str):
    script = json.dumps([{stage_key: {}}])
    with pytest.raises(NativeScriptError, match="forbidden"):
        validate_pipeline(script, collection="orders")


def test_validate_pipeline_rejects_unknown_stage():
    script = json.dumps([{"$weirdNewStage": {}}])
    with pytest.raises(NativeScriptError, match="not on the allowlist"):
        validate_pipeline(script, collection="orders")


def test_validate_pipeline_rejects_invalid_json():
    with pytest.raises(NativeScriptError, match="not valid JSON"):
        validate_pipeline("{ not json", collection="orders")


def test_validate_pipeline_rejects_non_array_top_level():
    with pytest.raises(NativeScriptError, match="must be a JSON array"):
        validate_pipeline('{"$match": {}}', collection="orders")


def test_validate_pipeline_rejects_empty_pipeline():
    with pytest.raises(NativeScriptError, match="empty"):
        validate_pipeline("[]", collection="orders")


def test_validate_pipeline_rejects_non_dict_stage():
    script = json.dumps(["$match"])
    with pytest.raises(NativeScriptError, match="not a dict"):
        validate_pipeline(script, collection="orders")


def test_validate_pipeline_rejects_multi_key_stage():
    script = json.dumps([{"$match": {}, "$sort": {}}])
    with pytest.raises(NativeScriptError, match="exactly one"):
        validate_pipeline(script, collection="orders")


def test_validate_pipeline_rejects_non_dollar_key():
    script = json.dumps([{"match": {}}])
    with pytest.raises(NativeScriptError, match=r"start with '\$'"):
        validate_pipeline(script, collection="orders")


# ---------------------------------------------------------------------
# preview_native_script — happy path
# ---------------------------------------------------------------------


def test_preview_returns_sample_docs():
    docs = [{"id": i, "status": None} for i in range(5)]
    c = _make_connector(collection_responses={"orders": [docs]})
    script = json.dumps([{"$match": {"status": None}}, {"$limit": 5}])

    res = _run(c.preview_native_script(
        script=script,
        language="mongo_pipeline:orders",
    ))

    assert res["statement_type"] == "AGGREGATE"
    assert res["target_tables"] == ["orders"]
    assert res["has_where_clause"] is True
    assert len(res["sample_rows"]) == 5
    assert res["sample_rows"][0] == {"id": 0, "status": None}
    assert res["language"] == "mongo_pipeline"


def test_preview_truncates_sample_at_10_docs():
    docs = [{"id": i} for i in range(50)]
    c = _make_connector(collection_responses={"orders": [docs]})
    script = json.dumps([{"$match": {}}])

    res = _run(c.preview_native_script(
        script=script,
        language="mongo_pipeline:orders",
    ))

    assert len(res["sample_rows"]) == 10
    assert any("truncated" in n for n in res["notes"])


# ---------------------------------------------------------------------
# preview_native_script — language-target overload
# ---------------------------------------------------------------------


def test_preview_requires_collection_in_language():
    c = _make_connector(collection_responses={})
    script = json.dumps([{"$match": {}}])

    with pytest.raises(NativeScriptError, match="target collection"):
        _run(c.preview_native_script(script=script, language=None))


def test_preview_rejects_wrong_language_prefix():
    c = _make_connector(collection_responses={})
    script = json.dumps([{"$match": {}}])

    with pytest.raises(NativeScriptError, match="mongo_pipeline:<collection>"):
        _run(c.preview_native_script(script=script, language="sql"))


def test_preview_rejects_empty_collection_name():
    c = _make_connector(collection_responses={})
    script = json.dumps([{"$match": {}}])

    with pytest.raises(NativeScriptError, match="no collection name"):
        _run(c.preview_native_script(script=script, language="mongo_pipeline:"))


# ---------------------------------------------------------------------
# preview_native_script — allowlist enforcement (forwarded)
# ---------------------------------------------------------------------


@pytest.mark.parametrize(
    "stage",
    [
        {"$out": "archive"},
        {"$merge": "archive"},
        {"$function": {"body": "function() { return 1; }"}},
        {"$where": "this.status === null"},
    ],
)
def test_preview_rejects_forbidden_stages_before_db_call(stage):
    c = _make_connector(collection_responses={"orders": [[{"x": 1}]]})
    script = json.dumps([stage])

    with pytest.raises(NativeScriptError, match="forbidden"):
        _run(c.preview_native_script(
            script=script,
            language="mongo_pipeline:orders",
        ))

    # Make sure no aggregate ran on the stub
    coll = _get_collection(c, "orders")
    assert coll.aggregate_calls == []


# ---------------------------------------------------------------------
# apply_native_script — same as preview today (read-only v1)
# ---------------------------------------------------------------------


def test_apply_runs_pipeline_and_returns_rows_returned():
    docs = [{"id": i} for i in range(7)]
    c = _make_connector(collection_responses={"orders": [docs]})
    script = json.dumps([{"$match": {}}])

    res = _run(c.apply_native_script(
        script=script,
        language="mongo_pipeline:orders",
    ))

    assert res["success"] is True
    assert res["statement_type"] == "AGGREGATE"
    assert res["target_tables"] == ["orders"]
    assert res["rows_affected"] == 0  # v1 is read-only
    assert res["rows_returned"] == 7


def test_apply_revalidates_allowlist_independently_of_preview():
    c = _make_connector(collection_responses={})
    script = json.dumps([{"$out": "archive"}])

    with pytest.raises(NativeScriptError):
        _run(c.apply_native_script(
            script=script,
            language="mongo_pipeline:orders",
        ))


# ---------------------------------------------------------------------
# install_schema_validators — v1 raises NotImplementedError
# ---------------------------------------------------------------------


def test_install_schema_validators_v1_not_implemented():
    c = _make_connector(collection_responses={})

    with pytest.raises(NotImplementedError, match="exec_mongodb"):
        _run(c.install_schema_validators(
            script="{}",
            language="mongo_pipeline:orders",
        ))
