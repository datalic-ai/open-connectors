"""execute_scoped on Redis — every key a command touches stays in-prefix.

The scope descriptor from apply_access_policy ({"key_prefix": ...}) is
enforced positionally against the command's key arguments before anything
reaches the server: out-of-prefix keys, unanchored SCAN patterns, commands
whose keys cannot be determined, and write commands are all refused. A
command that passes delegates verbatim to execute(), so paging and result
normalization are unchanged. All tests run against a stubbed client — no
live Redis.
"""
from __future__ import annotations

import asyncio
from unittest.mock import AsyncMock

import pytest

from datalic_db_core.read_only import ReadOnlyViolationError
from datalic_db_core import AccessDenied
from datalic_redis import RedisConnector

SCOPES = {"orders": {"key_prefix": "tenant:42:orders:"}}


def _conn() -> RedisConnector:
    conn = RedisConnector({"host": "localhost"})
    conn._client = AsyncMock()
    return conn


def test_in_prefix_get_executes():
    conn = _conn()
    conn._client.execute_command = AsyncMock(return_value="paid")
    resp = asyncio.run(conn.execute_scoped("GET tenant:42:orders:1", SCOPES))
    conn._client.execute_command.assert_awaited_once_with(
        "GET", "tenant:42:orders:1"
    )
    assert resp.rows == [{"result": "paid"}]


def test_in_prefix_multi_key_mget_executes():
    conn = _conn()
    conn._client.execute_command = AsyncMock(return_value=["a", "b"])
    resp = asyncio.run(
        conn.execute_scoped(
            "MGET tenant:42:orders:1 tenant:42:orders:2", SCOPES
        )
    )
    assert resp.row_count == 2


def test_one_key_outside_prefix_refuses_whole_command():
    conn = _conn()
    asyncio_run_refused = pytest.raises(AccessDenied, match="outside every policy key prefix")
    with asyncio_run_refused:
        asyncio.run(
            conn.execute_scoped(
                "MGET tenant:42:orders:1 tenant:7:orders:1", SCOPES
            )
        )
    conn._client.execute_command.assert_not_awaited()


def test_sibling_key_sharing_prefix_text_refuses():
    """The bound prefix ends with ':' so 'tenant:42:orders_secret' can
    never prefix-match 'tenant:42:orders:'."""
    conn = _conn()
    with pytest.raises(AccessDenied):
        asyncio.run(conn.execute_scoped("GET tenant:42:orders_secret", SCOPES))


def test_key_matching_any_of_multiple_scopes_executes():
    conn = _conn()
    conn._client.execute_command = AsyncMock(return_value="x")
    scopes = {
        "orders": {"key_prefix": "tenant:42:orders:"},
        "carts": {"key_prefix": "tenant:42:carts:"},
    }
    asyncio.run(conn.execute_scoped("GET tenant:42:carts:9", scopes))
    conn._client.execute_command.assert_awaited_once()


def test_scan_match_anchored_in_prefix_executes():
    conn = _conn()
    conn._client.scan = AsyncMock(return_value=(0, ["tenant:42:orders:1"]))
    resp = asyncio.run(
        conn.execute_scoped("SCAN 0 MATCH tenant:42:orders:*", SCOPES, max_rows=50)
    )
    # Delegates to execute() verbatim: max_rows drives the SCAN page size.
    conn._client.scan.assert_awaited_once_with(
        cursor=0, count=50, match="tenant:42:orders:*"
    )
    assert [r["key"] for r in resp.rows] == ["tenant:42:orders:1"]


@pytest.mark.parametrize(
    "command",
    [
        "SCAN 0 MATCH *",  # bare wildcard
        "SCAN 0 MATCH tenant:*",  # anchored above the tenant prefix
        "SCAN 0 MATCH orders:*",  # different namespace
        "SCAN 0",  # no MATCH at all — whole keyspace
    ],
)
def test_scan_not_anchored_in_prefix_refuses(command):
    conn = _conn()
    with pytest.raises(AccessDenied):
        asyncio.run(conn.execute_scoped(command, SCOPES))
    conn._client.scan.assert_not_awaited()


@pytest.mark.parametrize(
    "command",
    [
        "DBSIZE",  # whole keyspace
        "FT.SEARCH idx-orders *",  # index spans arbitrary keys
        "INFO",  # server-wide
        "XINFO STREAM tenant:42:orders:events",  # key position not tabled
        "GET",  # key argument missing entirely
    ],
)
def test_undeterminable_keys_refuse(command):
    """A read command whose key arguments cannot be positionally checked
    is refused — fail closed, never guessed."""
    conn = _conn()
    with pytest.raises(AccessDenied):
        asyncio.run(conn.execute_scoped(command, SCOPES))
    conn._client.execute_command.assert_not_awaited()


@pytest.mark.parametrize(
    "command",
    [
        "SET tenant:42:orders:1 paid",  # in-prefix write is still a write
        "DEL tenant:42:orders:1",
        "EVAL 'return 1' 0",  # Lua — not on the read allow-list
    ],
)
def test_write_and_script_commands_hit_read_only_guard(command):
    """The repo's read-only guard stays in the scoped path (default-deny),
    even when allow_writes is set on the connection."""
    conn = RedisConnector({"host": "localhost", "allow_writes": True})
    conn._client = AsyncMock()
    with pytest.raises(ReadOnlyViolationError):
        asyncio.run(conn.execute_scoped(command, SCOPES))
    conn._client.execute_command.assert_not_awaited()


def test_non_string_payload_refuses():
    conn = _conn()
    with pytest.raises(ValueError, match="command string"):
        asyncio.run(conn.execute_scoped({"command": "GET"}, SCOPES))


def test_empty_scopes_refuse():
    conn = _conn()
    with pytest.raises(AccessDenied, match="no scopes"):
        asyncio.run(conn.execute_scoped("GET tenant:42:orders:1", {}))


@pytest.mark.parametrize(
    "descriptor",
    [
        "tenant:42:orders:",  # bare string, not the descriptor dict
        {"prefix": "tenant:42:orders:"},  # wrong key
        {"key_prefix": ""},  # empty prefix would match everything
        {"key_prefix": 42},  # non-string
    ],
)
def test_malformed_scope_descriptor_refuses(descriptor):
    conn = _conn()
    with pytest.raises(AccessDenied, match="key-prefix descriptor"):
        asyncio.run(
            conn.execute_scoped("GET tenant:42:orders:1", {"orders": descriptor})
        )
    conn._client.execute_command.assert_not_awaited()


def test_json_mget_checks_all_keys_but_trailing_path():
    conn = _conn()
    conn._client.execute_command = AsyncMock(return_value=["{}", "{}"])
    asyncio.run(
        conn.execute_scoped(
            "JSON.MGET tenant:42:orders:1 tenant:42:orders:2 $.total", SCOPES
        )
    )
    conn._client.execute_command.assert_awaited_once()
    with pytest.raises(AccessDenied):
        asyncio.run(
            conn.execute_scoped(
                "JSON.MGET tenant:42:orders:1 tenant:7:orders:2 $.total", SCOPES
            )
        )
