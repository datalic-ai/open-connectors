"""Write and DDL ops are refused: ReadOnlyViolationError in the default
read-only mode; a clear NotImplementedError even when writes are allowed
(v1 implements no write path at all)."""

import asyncio

import pytest

from datalic_db_core.read_only import ReadOnlyViolationError

from datalic_qdrant import QdrantConnector
from tests.fake_client import FakeQdrantClient


def _run(coro):
    return asyncio.new_event_loop().run_until_complete(coro)


WRITE_OPS = [
    "upsert", "delete", "set_payload", "delete_payload",
    "create_collection", "delete_collection", "create_payload_index",
]


@pytest.mark.parametrize("op", WRITE_OPS)
def test_write_op_refused_in_read_only_mode(op):
    conn = QdrantConnector({"host": "localhost"})
    conn._client = FakeQdrantClient()
    with pytest.raises(ReadOnlyViolationError):
        _run(conn.execute({"op": op, "collection": "articles"}))


def test_write_op_with_allow_writes_is_still_not_implemented():
    conn = QdrantConnector({"host": "localhost", "allow_writes": True})
    conn._client = FakeQdrantClient()
    with pytest.raises(NotImplementedError, match="upsert"):
        _run(conn.execute({"op": "upsert", "collection": "articles"}))


def test_read_only_refusal_happens_before_any_client_call():
    conn = QdrantConnector({"host": "localhost"})
    fake = FakeQdrantClient()
    conn._client = fake
    with pytest.raises(ReadOnlyViolationError):
        _run(conn.execute({"op": "delete", "collection": "articles"}))
    assert fake.calls == []
