"""PostgreSQL SupportsLocks + SupportsKillQuery — catalog query + row mapping.

Uses the no-live-DB fake-asyncpg-pool pattern shared with test_constraints.py so
we can assert the dialect SQL (pg_locks join, pg_cancel/terminate_backend) and
the row → LockInfo mapping without a server.
"""

import asyncio
from contextlib import asynccontextmanager

import pytest

from datalic_db_core import (
    KILL_MODE_CANCEL,
    KILL_MODE_TERMINATE,
    SupportsKillQuery,
    SupportsLocks,
)
from datalic_postgresql.connector import PostgreSQLConnector


class _Conn:
    def __init__(self, rows=None, scalar=None):
        self.rows = rows or []
        self.scalar = scalar
        self.calls = []

    async def fetch(self, sql, *params):
        self.calls.append((sql, params))
        return self.rows

    async def fetchval(self, sql, *params):
        self.calls.append((sql, params))
        return self.scalar


class _Pool:
    def __init__(self, conn):
        self._conn = conn

    @asynccontextmanager
    async def acquire(self):
        yield self._conn


def _connector(rows=None, scalar=None):
    conn = PostgreSQLConnector.__new__(PostgreSQLConnector)
    conn._schema = "public"
    conn._pool = _Pool(_Conn(rows, scalar))
    return conn


def test_connector_satisfies_both_protocols():
    c = _connector()
    assert isinstance(c, SupportsLocks)
    assert isinstance(c, SupportsKillQuery)


def test_get_locks_reads_pg_locks_joined_to_activity_excluding_self():
    conn = _connector()
    asyncio.run(conn.get_locks())
    sql, _ = conn._pool._conn.calls[0]
    assert "pg_locks" in sql
    assert "pg_stat_activity" in sql
    assert "pg_backend_pid()" in sql  # our own backend excluded
    assert "ORDER BY l.granted ASC" in sql  # waiting locks surface first


def test_get_locks_maps_rows_including_wait_state():
    conn = _connector(rows=[
        {"pid": "42", "lock_type": "relation", "mode": "AccessShareLock",
         "granted": True, "relation": "orders", "database": "shop",
         "query": "SELECT * FROM orders", "wait_event_type": None, "wait_event": None},
        {"pid": "43", "lock_type": "tuple", "mode": "RowExclusiveLock",
         "granted": False, "relation": "orders", "database": "shop",
         "query": "UPDATE orders SET …", "wait_event_type": "Lock",
         "wait_event": "transactionid"},
    ])
    locks = asyncio.run(conn.get_locks())
    held, waiting = locks[0], locks[1]
    assert held.granted is True and held.relation == "orders"
    assert held.wait_event is None
    assert waiting.granted is False
    assert waiting.wait_event == "Lock: transactionid"


def test_kill_query_terminate_uses_pg_terminate_backend():
    conn = _connector(scalar=True)
    ok = asyncio.run(conn.kill_query("42", KILL_MODE_TERMINATE))
    assert ok is True
    sql, params = conn._pool._conn.calls[0]
    assert "pg_terminate_backend" in sql
    assert params == (42,)  # pid bound as an int, parameterized


def test_kill_query_cancel_uses_pg_cancel_backend():
    conn = _connector(scalar=True)
    asyncio.run(conn.kill_query("99", KILL_MODE_CANCEL))
    sql, params = conn._pool._conn.calls[0]
    assert "pg_cancel_backend" in sql
    assert params == (99,)


def test_kill_query_defaults_to_terminate():
    conn = _connector(scalar=True)
    asyncio.run(conn.kill_query("7"))
    sql, _ = conn._pool._conn.calls[0]
    assert "pg_terminate_backend" in sql


def test_kill_query_rejects_unknown_mode():
    conn = _connector(scalar=True)
    with pytest.raises(ValueError):
        asyncio.run(conn.kill_query("42", "obliterate"))


def test_kill_query_rejects_non_integer_pid():
    conn = _connector(scalar=True)
    with pytest.raises(ValueError):
        asyncio.run(conn.kill_query("not-a-pid", KILL_MODE_TERMINATE))
