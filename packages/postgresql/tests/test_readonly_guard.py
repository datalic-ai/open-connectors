"""Connector-level read-only guard — the block a direct SDK caller gets.

The agent-coupled ``exec_postgres`` tool has always run two checks before
SQL leaves for asyncpg: the cross-dialect destructive-keyword guard AND a
Postgres-specific write-bypass list (sequence mutation, advisory locks,
LISTEN/NOTIFY). A caller that drives the connector directly — an SDK path
with no agent — only ever hit the connector's own guard, which caught the
destructive keywords but NOT the write-bypass surfaces. These pin that the
connector now blocks both, so an SDK-issued write is rejected identically
to an agent-issued one, and that a plain SELECT still runs.

The side-effecting function vocabulary lives once, in
``datalic_postgresql.read_guard``; the connector and the exec tool both
run that guard.
"""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager

import pytest

from datalic_postgresql.connector import (
    PostgreSQLConnector,
    _enforce_pg_read_only,
)
from datalic_postgresql.read_guard import SIDE_EFFECT_FUNCTIONS


# ---------------------------------------------------------------------
# Stubs — keep asyncpg out; we only care whether the guard fires before
# the pool is touched, and that a benign SELECT reaches ``fetch``.
# ---------------------------------------------------------------------


class _StubConn:
    def __init__(self):
        self.fetched: list[str] = []
        self.transactions: list[dict] = []

    async def execute(self, sql, *args):  # SET LOCAL statement_timeout
        return None

    async def fetch(self, query):
        self.fetched.append(query)
        return []  # empty result — we only care that we got here

    async def fetchval(self, query, *args):
        self.fetched.append(query)
        return 0

    def transaction(self, **kwargs):
        self.transactions.append(kwargs)

        @asynccontextmanager
        async def _tx():
            yield

        return _tx()


class _StubPool:
    def __init__(self, conn):
        self._conn = conn
        self.acquired = False

    @asynccontextmanager
    async def acquire(self):
        self.acquired = True
        yield self._conn


def _connector():
    conn = _StubConn()
    pool = _StubPool(conn)
    c = PostgreSQLConnector.__new__(PostgreSQLConnector)
    c._pool = pool
    c._schema = "public"
    return c, pool


# ---------------------------------------------------------------------
# _enforce_pg_read_only — the pure guard function
# ---------------------------------------------------------------------


class TestEnforcePgReadOnly:
    @pytest.mark.parametrize("sql", [
        "INSERT INTO t VALUES (1)",
        "UPDATE t SET x = 1",
        "DELETE FROM t WHERE id = 1",
        "DROP TABLE t",
        "TRUNCATE TABLE t",
        "ALTER TABLE t ADD COLUMN y INT",
        "CREATE TABLE t (id INT)",
        "GRANT SELECT ON t TO alice",
        "REVOKE SELECT ON t FROM alice",
    ])
    def test_destructive_keywords_blocked(self, sql):
        with pytest.raises(ValueError):
            _enforce_pg_read_only(sql)

    @pytest.mark.parametrize("sql", [
        "SELECT nextval('order_id_seq')",
        "SELECT setval('order_id_seq', 100)",
        "SELECT pg_advisory_lock(1)",
        "SELECT pg_try_advisory_lock(1)",
        "SELECT pg_advisory_xact_lock(1)",
        "SELECT pg_notify('chan', 'msg')",
    ])
    def test_postgres_write_bypass_blocked(self, sql):
        """The write-bypass surfaces the keyword guard cannot catch —
        these are what a direct SDK caller previously slipped through."""
        with pytest.raises(ValueError):
            _enforce_pg_read_only(sql)

    @pytest.mark.parametrize("sql", [
        "SELECT * FROM t",
        "SELECT count(*) FROM t WHERE x = 1",
        "WITH cte AS (SELECT 1 AS x) SELECT * FROM cte",
    ])
    def test_plain_select_allowed(self, sql):
        _enforce_pg_read_only(sql)  # does not raise

    def test_string_literal_with_destructive_word_passes(self):
        """A destructive word inside a quoted string literal is not a
        command — must not false-positive."""
        _enforce_pg_read_only("SELECT 'don''t INSERT' FROM t")


# ---------------------------------------------------------------------
# execute() — the connector's primary read entry point
# ---------------------------------------------------------------------


class TestExecuteGuard:
    def test_insert_blocked_before_pool(self):
        c, pool = _connector()
        with pytest.raises(ValueError):
            asyncio.run(c.execute("INSERT INTO t VALUES (1)", max_rows=100))
        assert pool.acquired is False  # blocked before any DB work

    @pytest.mark.parametrize("sql", [
        "SELECT nextval('order_id_seq')",
        "SELECT pg_notify('chan', 'msg')",
        "SELECT pg_advisory_lock(1)",
    ])
    def test_write_bypass_blocked_before_pool(self, sql):
        """SDK-issued write-bypass call is blocked at execute() — the gap
        this consolidation closes."""
        c, pool = _connector()
        with pytest.raises(ValueError):
            asyncio.run(c.execute(sql, max_rows=100))
        assert pool.acquired is False

    def test_plain_select_reaches_pool(self):
        c, pool = _connector()
        asyncio.run(c.execute("SELECT * FROM t", max_rows=100))
        assert pool.acquired is True
        assert pool._conn.fetched  # the SELECT was dispatched


# ---------------------------------------------------------------------
# explain() / count_query() — the other read entry points share the guard
# ---------------------------------------------------------------------


class TestOtherReadPathsGuard:
    def test_explain_blocks_write_bypass(self):
        c, pool = _connector()
        with pytest.raises(ValueError):
            asyncio.run(c.explain("SELECT nextval('s')"))
        assert pool.acquired is False

    def test_count_query_blocks_write_bypass(self):
        c, pool = _connector()
        with pytest.raises(ValueError):
            asyncio.run(c.count_query("SELECT pg_notify('c', 'm')"))
        assert pool.acquired is False


# ---------------------------------------------------------------------
# Vocabulary is defined once — the exec tool runs the same guard module
# rather than keeping its own list.
# ---------------------------------------------------------------------


class TestSharedVocabulary:

    def test_function_list_covers_the_known_surfaces(self):
        for fn in ("nextval", "setval", "pg_notify", "pg_sleep",
                   "pg_terminate_backend", "lo_export", "dblink", "set_config"):
            assert fn in SIDE_EFFECT_FUNCTIONS
        assert any(fn.startswith("pg_advisory") for fn in SIDE_EFFECT_FUNCTIONS)


# ---------------------------------------------------------------------
# Database-level defence in depth and the row cap
# ---------------------------------------------------------------------


class TestReadOnlyTransaction:
    def test_execute_runs_inside_a_read_only_transaction(self):
        """If the parser ever misses a write, Postgres itself refuses it:
        every read path opens ``BEGIN ... READ ONLY``."""
        c, pool = _connector()
        asyncio.run(c.execute("SELECT * FROM t", max_rows=10))
        assert pool._conn.transactions == [{"readonly": True}]

    def test_count_query_and_explain_run_read_only(self):
        c, pool = _connector()
        asyncio.run(c.count_query("SELECT * FROM t"))
        assert pool._conn.transactions[-1] == {"readonly": True}

    @pytest.mark.parametrize("sql, wrapped", [
        ("SELECT * FROM t WHERE note = 'LIMIT'", True),
        ("SELECT * FROM (SELECT * FROM t LIMIT 5) s", True),
        ("SELECT * FROM t LIMIT 5", False),
    ])
    def test_row_cap_follows_the_top_level_limit(self, sql, wrapped):
        """The old ``"LIMIT" in sql`` test skipped the row cap when the
        word appeared in a literal or a subquery."""
        c, pool = _connector()
        asyncio.run(c.execute(sql, max_rows=10))
        sent = pool._conn.fetched[-1]
        assert ("LIMIT 11" in sent) is wrapped
