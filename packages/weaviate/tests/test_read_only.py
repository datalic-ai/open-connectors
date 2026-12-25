"""Write and DDL ops are refused: ReadOnlyViolationError by default, and
NotImplementedError even with allow_writes (writes are not implemented in
this connector version)."""

import asyncio

import pytest

from datalic_db_core.read_only import ReadOnlyViolationError

from tests.fake_client import FakeWeaviateClient, collection_config, make_connector


def _run(coro):
    return asyncio.new_event_loop().run_until_complete(coro)


def _fake() -> FakeWeaviateClient:
    fake = FakeWeaviateClient()
    fake.add_collection("Articles", config=collection_config())
    return fake


@pytest.mark.parametrize("op", [
    "insert", "insert_many", "update", "replace", "delete",
    "delete_by_filter", "batch",
    "create_collection", "delete_collection", "update_collection",
    "add_property", "create_tenant", "delete_tenants",
])
def test_write_ops_refused_read_only(op):
    conn = make_connector(_fake())
    with pytest.raises(ReadOnlyViolationError):
        _run(conn.execute({"op": op, "collection": "Articles"}))


def test_write_op_with_allow_writes_still_not_implemented():
    conn = make_connector(_fake(), allow_writes=True)
    with pytest.raises(NotImplementedError):
        _run(conn.execute({"op": "insert", "collection": "Articles"}))


def test_write_refusal_happens_before_collection_lookup():
    """The refusal must not depend on the collection existing — a write op
    against an unknown collection is still a read-only refusal, not a
    lookup error."""
    conn = make_connector(FakeWeaviateClient())
    with pytest.raises(ReadOnlyViolationError):
        _run(conn.execute({"op": "delete", "collection": "Nope"}))
