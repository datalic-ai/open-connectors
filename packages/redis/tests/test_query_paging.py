"""SCAN cursor paging in execute() + count_query for the result grid.

Redis SCAN is not offset-addressable: each call returns its own opaque cursor,
and the grid threads that token to walk the whole keyspace. These tests drive
execute()/count_query against a mock client (no live Redis), asserting the
cursor is threaded in, surfaced as next_cursor, and that completion (cursor 0)
ends paging. count_query counts keys: DBSIZE for the whole keyspace, a full
SCAN enumeration for a MATCH pattern.
"""
from __future__ import annotations

import asyncio
from unittest.mock import AsyncMock

from datalic_db_core import SupportsQueryCount
from datalic_redis import RedisConnector, CAPABILITIES


def _conn() -> RedisConnector:
    return RedisConnector({"host": "localhost"})


def test_scan_first_page_threads_cursor_zero_and_surfaces_next():
    conn = _conn()
    conn._client = AsyncMock()
    conn._client.scan = AsyncMock(return_value=(48, ["user:1", "user:2"]))
    resp = asyncio.run(conn.execute("SCAN 0 MATCH user:* COUNT 100", max_rows=100))
    # First page starts at cursor 0; page size drives COUNT.
    conn._client.scan.assert_awaited_once_with(cursor=0, count=100, match="user:*")
    assert resp.columns == ["key"]
    assert [r["key"] for r in resp.rows] == ["user:1", "user:2"]
    # Non-zero SCAN cursor → an opaque next_cursor and a further page exists.
    assert resp.next_cursor == "48"
    assert resp.truncated is True


def test_scan_threads_supplied_cursor():
    conn = _conn()
    conn._client = AsyncMock()
    conn._client.scan = AsyncMock(return_value=(0, ["user:3"]))
    resp = asyncio.run(conn.execute("SCAN 0 MATCH user:*", max_rows=50, cursor="48"))
    # The grid's threaded cursor replaces the user's positional 0.
    conn._client.scan.assert_awaited_once_with(cursor=48, count=50, match="user:*")
    # SCAN returned cursor 0 → scan complete, no further page.
    assert resp.next_cursor is None
    assert resp.truncated is False


def test_scan_decodes_bytes_keys():
    conn = _conn()
    conn._client = AsyncMock()
    conn._client.scan = AsyncMock(return_value=(0, [b"user:1", b"user:2"]))
    resp = asyncio.run(conn.execute("SCAN 0", max_rows=10))
    assert [r["key"] for r in resp.rows] == ["user:1", "user:2"]


def test_non_scan_command_ignores_cursor_and_is_single_page():
    conn = _conn()
    conn._client = AsyncMock()
    conn._client.execute_command = AsyncMock(return_value="alice")
    resp = asyncio.run(conn.execute("GET user:1", cursor="48"))
    assert resp.next_cursor is None
    assert resp.truncated is False
    assert resp.rows == [{"result": "alice"}]


def test_count_query_uses_dbsize_for_whole_keyspace():
    conn = _conn()
    conn._client = AsyncMock()
    conn._client.dbsize = AsyncMock(return_value=12480)
    conn._client.scan = AsyncMock()
    assert asyncio.run(conn.count_query("SCAN 0")) == 12480
    conn._client.dbsize.assert_awaited_once()
    conn._client.scan.assert_not_awaited()  # no enumeration needed for "*"


def test_count_query_enumerates_for_match_pattern():
    conn = _conn()
    conn._client = AsyncMock()
    # Two SCAN batches, terminating when the cursor returns to 0.
    conn._client.scan = AsyncMock(side_effect=[(7, ["user:1", "user:2"]), (0, ["user:3"])])
    conn._client.dbsize = AsyncMock()
    total = asyncio.run(conn.count_query("SCAN 0 MATCH user:*"))
    assert total == 3
    assert conn._client.scan.await_count == 2
    conn._client.dbsize.assert_not_awaited()


def test_count_query_rejects_non_scan_command():
    conn = _conn()
    try:
        asyncio.run(conn.count_query("GET user:1"))
        raise AssertionError("expected ValueError for a non-SCAN count")
    except ValueError as exc:
        assert "SCAN" in str(exc)


def test_connector_satisfies_query_count_protocol():
    assert isinstance(_conn(), SupportsQueryCount)


def test_capabilities_declare_paging():
    assert CAPABILITIES.paging is True
