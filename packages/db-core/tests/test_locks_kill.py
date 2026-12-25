"""Tests for the lock-inspection + kill-session protocols.

Pins the ``SupportsLocks`` / ``SupportsKillQuery`` ``isinstance`` gates, the
``LockInfo`` shape, and the cross-process kill-mode vocabulary so a refactor
can't silently drop a branch or rename a token.
"""

import pytest

from datalic_db_core import (
    KILL_MODE_CANCEL,
    KILL_MODE_TERMINATE,
    KILL_MODES,
    LockInfo,
    SupportsKillQuery,
    SupportsLocks,
)


class _MockLockLister:
    async def get_locks(self):
        return [
            LockInfo(pid="42", lock_type="relation", mode="AccessShareLock",
                     granted=True, relation="orders", query="SELECT * FROM orders"),
            LockInfo(pid="43", lock_type="tuple", mode="RowExclusiveLock",
                     granted=False, relation="orders", query="UPDATE orders SET …",
                     wait_event="transactionid"),
        ]


class _MockKiller:
    async def kill_query(self, pid, mode=KILL_MODE_TERMINATE):
        if mode not in KILL_MODES:
            raise ValueError(f"unknown kill mode: {mode}")
        return True


class _NotAMonitor:
    async def get_indexes(self, table, schema=None):
        return []


def test_isinstance_gate_recognizes_lock_lister():
    assert isinstance(_MockLockLister(), SupportsLocks)


def test_isinstance_gate_recognizes_killer():
    assert isinstance(_MockKiller(), SupportsKillQuery)


def test_isinstance_gates_are_independent():
    # A lock lister is not necessarily a killer, and vice versa — the two
    # affordances gate separately so the UI can offer one without the other.
    assert not isinstance(_MockLockLister(), SupportsKillQuery)
    assert not isinstance(_MockKiller(), SupportsLocks)
    assert not isinstance(_NotAMonitor(), SupportsLocks)
    assert not isinstance(_NotAMonitor(), SupportsKillQuery)


def test_kill_modes_vocabulary_is_cancel_and_terminate():
    assert KILL_MODES == (KILL_MODE_CANCEL, KILL_MODE_TERMINATE)


@pytest.mark.asyncio
async def test_get_locks_returns_typed_locks_with_wait_state():
    locks = await _MockLockLister().get_locks()
    assert {lk.granted for lk in locks} == {True, False}
    blocked = next(lk for lk in locks if not lk.granted)
    assert blocked.relation == "orders"
    assert blocked.wait_event == "transactionid"


@pytest.mark.asyncio
async def test_kill_query_accepts_known_modes():
    killer = _MockKiller()
    assert await killer.kill_query("42", KILL_MODE_CANCEL) is True
    assert await killer.kill_query("42", KILL_MODE_TERMINATE) is True


@pytest.mark.asyncio
async def test_kill_query_rejects_unknown_mode():
    with pytest.raises(ValueError):
        await _MockKiller().kill_query("42", "obliterate")


def test_lockinfo_extra_defaults_to_none_per_instance():
    a, b = LockInfo(pid="1"), LockInfo(pid="2")
    assert a.extra is None and b.extra is None
    assert a.granted is True  # default: a reported lock is held unless flagged waiting
