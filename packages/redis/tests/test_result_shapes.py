"""Command results and the read allowlist, pinned on the shared Redis driver.

Two symptoms motivated these tests:

- ``SMEMBERS`` (and the other set commands) came back as a single row holding
  the Python ``set`` repr, because redis-py returns a set and the result
  normaliser had no branch for it — the grid showed nothing usable.
- ``MEMORY USAGE <key>`` is a read the driver itself relies on, but it was not
  on the read allowlist, so a query asking for a key's size was refused.
"""

from __future__ import annotations

import asyncio
from unittest.mock import AsyncMock

import pytest

from datalic_redis import DragonflyConnector, KeyDBConnector, RedisConnector, ValkeyConnector
from datalic_redis.connector import SAFE_COMMANDS, _normalize_redis_result

ALL = pytest.mark.parametrize(
    "cls", [RedisConnector, ValkeyConnector, DragonflyConnector, KeyDBConnector]
)


def test_set_result_becomes_one_sorted_row_per_member():
    """A set reply is one row per member, sorted for a stable grid."""
    assert _normalize_redis_result("SMEMBERS", {"b", "a", "c"}, ["SMEMBERS", "k"]) == [
        {"member": "a"}, {"member": "b"}, {"member": "c"},
    ]


def test_empty_set_result_is_an_empty_marker_row():
    """An empty set keeps the single null-row shape other empty replies use."""
    assert _normalize_redis_result("SMEMBERS", set(), ["SMEMBERS", "k"]) == [{"result": None}]


def test_mixed_type_set_members_sort_without_error():
    """Members of different types still sort (by their text)."""
    rows = _normalize_redis_result("SUNION", {1, "a"}, ["SUNION", "x", "y"])
    assert [r["member"] for r in rows] == [1, "a"]


def test_memory_usage_is_on_the_read_allowlist():
    """The two-word command is a read."""
    assert "MEMORY USAGE" in SAFE_COMMANDS


@ALL
def test_memory_usage_runs_and_passes_the_read_only_guard(cls):
    """MEMORY USAGE executes on every family key and is not refused as a write."""
    conn = cls({"host": "localhost"})
    conn._client = AsyncMock()
    conn._client.execute_command = AsyncMock(return_value=48)
    conn.enforce_read_only("MEMORY USAGE user:1")
    res = asyncio.new_event_loop().run_until_complete(conn.execute("MEMORY USAGE user:1"))
    assert res.rows == [{"result": 48}]
    conn._client.execute_command.assert_awaited_once_with("MEMORY", "USAGE", "user:1")


@ALL
def test_memory_doctor_is_still_refused(cls):
    """Only the USAGE subcommand is allowed; other MEMORY subcommands are not."""
    with pytest.raises(ValueError):
        asyncio.new_event_loop().run_until_complete(
            cls({"host": "localhost"}).execute("MEMORY PURGE")
        )
