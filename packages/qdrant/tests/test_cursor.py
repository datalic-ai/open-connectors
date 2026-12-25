"""Scroll cursor round-trip: execute() surfaces Qdrant's next-page offset as
an opaque next_cursor token, and feeding that token back as ``cursor``
resumes the scroll from exactly that offset — for int and UUID point ids."""

import asyncio
import uuid

import pytest

from datalic_qdrant import QdrantConnector
from datalic_qdrant.connector import _decode_cursor, _encode_cursor
from tests.fake_client import FakeQdrantClient, record


def _run(coro):
    return asyncio.new_event_loop().run_until_complete(coro)


def _connector(fake):
    conn = QdrantConnector({"host": "localhost"})
    conn._client = fake
    return conn


def test_scroll_surfaces_next_offset_as_cursor_and_round_trips():
    fake = FakeQdrantClient(scroll_result=([record(1, {})], 17))
    conn = _connector(fake)
    page1 = _run(conn.execute({"op": "scroll", "collection": "c", "limit": 1}))
    assert fake.last_call("scroll")["offset"] is None  # first page
    assert page1.next_cursor is not None
    assert page1.truncated is True

    fake2 = FakeQdrantClient(scroll_result=([record(17, {})], None))
    conn2 = _connector(fake2)
    page2 = _run(conn2.execute(
        {"op": "scroll", "collection": "c", "limit": 1}, cursor=page1.next_cursor,
    ))
    # The threaded token resumes from the exact offset Qdrant handed back.
    assert fake2.last_call("scroll")["offset"] == 17
    assert page2.next_cursor is None
    assert page2.truncated is False


def test_uuid_offset_round_trips_as_string():
    pid = uuid.uuid4()
    token = _encode_cursor(pid)
    assert _decode_cursor(token) == str(pid)


def test_int_offset_round_trips_as_int():
    token = _encode_cursor(31337)
    assert _decode_cursor(token) == 31337
    assert _encode_cursor(None) is None
    assert _decode_cursor(None) is None
    assert _decode_cursor("") is None


def test_cursor_can_also_ride_inside_the_query_dict():
    fake = FakeQdrantClient(scroll_result=([], None))
    conn = _connector(fake)
    _run(conn.execute({"op": "scroll", "collection": "c", "cursor": _encode_cursor(5)}))
    assert fake.last_call("scroll")["offset"] == 5


def test_bool_cursor_is_rejected():
    """bool is an int subclass — True must not decode as point id 1."""
    with pytest.raises(ValueError, match="invalid scroll cursor"):
        _decode_cursor(True)
