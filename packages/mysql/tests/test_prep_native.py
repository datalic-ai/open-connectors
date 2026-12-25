"""Tests for MysqlPrepNativeMixin.

Mocks aiomysql's pool/connection/cursor so each test runs without a
real MySQL. Walker logic + allowlist tests live in datalic-db-core
(73 cases). These tests focus on the MySQL-specific delegation:

  - Mixin is composed onto MySQLConnector and Protocol fields surface
  - preview_native_script:
      * runs inside a transaction we ALWAYS roll back
      * forwards SELECT row samples (capped at 10)
      * captures rows-affected from cursor.rowcount on UPDATE / DELETE
        / INSERT
      * raises NativeScriptError on disallowed scripts (DROP, UPDATE-
        without-WHERE, multi-statement, etc.) BEFORE opening a
        transaction — no DB round-trip wasted on rejected input
  - apply_native_script:
      * re-validates from scratch (defense in depth)
      * SELECT path returns rows_returned
      * UPDATE / DELETE path returns rows_affected from cursor.rowcount
  - install_schema_validators:
      * accepts CREATE [UNIQUE] INDEX
      * rejects everything outside the validator allowlist

Refs:
  Companion: datalic-ai/datalic-db-core (sqlglot allowlist walker)
  Tracking: P2
"""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from typing import List, Optional

import pytest

from datalic_db_core.prep_native import NativeScriptError
from datalic_mysql import MySQLConnector
from datalic_mysql.prep_native import (
    MysqlPrepNativeMixin,
    _normalize_rowcount,
)


def _run(coro):
    return asyncio.new_event_loop().run_until_complete(coro)


# ---------------------------------------------------------------------
# Stub aiomysql pool / connection / cursor
# ---------------------------------------------------------------------


class _StubCursor:
    """aiomysql cursor stub — supports execute / fetchall / rowcount."""

    def __init__(
        self,
        *,
        fetch_responses: Optional[List[List[dict]]] = None,
        rowcount_responses: Optional[List[int]] = None,
    ):
        self._fetch_responses = list(fetch_responses or [])
        self._rowcount_responses = list(rowcount_responses or [])
        self._current_rows: List[dict] = []
        self.queries: List[str] = []
        self.rowcount: int = -1

    async def __aenter__(self):
        return self

    async def __aexit__(self, *a):
        return None

    async def execute(self, query: str, params=None):
        self.queries.append(query)
        if self._fetch_responses:
            self._current_rows = self._fetch_responses.pop(0)
        if self._rowcount_responses:
            self.rowcount = self._rowcount_responses.pop(0)
        else:
            self.rowcount = len(self._current_rows)

    async def fetchall(self):
        return list(self._current_rows)


class _StubConn:
    """aiomysql connection stub. Tracks transaction lifecycle."""

    def __init__(self, cursor: _StubCursor):
        self._cursor = cursor
        self.began = False
        self.committed = False
        self.rolled_back = False

    def cursor(self, cursor_class=None):
        return self._cursor

    async def begin(self):
        self.began = True

    async def commit(self):
        self.committed = True

    async def rollback(self):
        self.rolled_back = True


class _StubPool:
    def __init__(self, conn: _StubConn):
        self._conn = conn

    @asynccontextmanager
    async def acquire(self):
        yield self._conn


def _make_connector(
    *,
    fetch_responses: Optional[List[List[dict]]] = None,
    rowcount_responses: Optional[List[int]] = None,
) -> MySQLConnector:
    c = MySQLConnector({"database": "test"})
    cursor = _StubCursor(
        fetch_responses=fetch_responses,
        rowcount_responses=rowcount_responses,
    )
    c._pool = _StubPool(_StubConn(cursor))
    return c


# ---------------------------------------------------------------------
# Mixin composition + Protocol fields
# ---------------------------------------------------------------------


def test_connector_composes_prep_native_mixin():
    assert issubclass(MySQLConnector, MysqlPrepNativeMixin)


def test_protocol_fields_set():
    c = MySQLConnector({"database": "test"})
    assert c.script_language == "sql"
    assert c.supports_native_script is True


def test_methods_defined_on_connector():
    c = MySQLConnector({"database": "test"})
    assert hasattr(c, "preview_native_script")
    assert hasattr(c, "apply_native_script")
    assert hasattr(c, "install_schema_validators")


# ---------------------------------------------------------------------
# preview_native_script — happy paths
# ---------------------------------------------------------------------


def test_preview_select_returns_sample_rows():
    rows = [{"id": i, "name": f"row{i}"} for i in range(5)]
    c = _make_connector(fetch_responses=[rows])

    res = _run(c.preview_native_script(
        script="SELECT * FROM orders WHERE total > 100",
    ))

    assert res["statement_type"] == "SELECT"
    assert res["target_tables"] == ["orders"]
    assert res["rows_affected_estimate"] is None
    assert len(res["sample_rows"]) == 5
    assert res["sample_rows"][0] == {"id": 0, "name": "row0"}
    assert res["language"] == "sql"


def test_preview_select_truncates_sample_at_10_rows():
    rows = [{"id": i} for i in range(50)]
    c = _make_connector(fetch_responses=[rows])

    res = _run(c.preview_native_script(script="SELECT * FROM orders"))

    assert len(res["sample_rows"]) == 10
    assert any("truncated" in n for n in res["notes"])


def test_preview_update_captures_rows_affected_from_rowcount():
    c = _make_connector(rowcount_responses=[42])

    res = _run(c.preview_native_script(
        script="UPDATE orders SET status='archived' WHERE id < 100",
    ))

    assert res["statement_type"] == "UPDATE"
    assert res["target_tables"] == ["orders"]
    assert res["has_where_clause"] is True
    assert res["rows_affected_estimate"] == 42
    assert res["sample_rows"] == []


def test_preview_delete_captures_rows_affected():
    c = _make_connector(rowcount_responses=[3])

    res = _run(c.preview_native_script(
        script="DELETE FROM orders WHERE created_at < '2020-01-01'",
    ))

    assert res["statement_type"] == "DELETE"
    assert res["rows_affected_estimate"] == 3


def test_preview_insert_captures_rows_affected():
    c = _make_connector(rowcount_responses=[7])

    res = _run(c.preview_native_script(
        script="INSERT INTO archive (id, payload) VALUES (1, 'x')",
    ))

    assert res["statement_type"] == "INSERT"
    assert res["rows_affected_estimate"] == 7


def test_preview_treats_negative_rowcount_as_unknown():
    """aiomysql returns -1 when the operation has no row count
    (some DDL paths). We surface that as None, not 0."""
    c = _make_connector(rowcount_responses=[-1])

    res = _run(c.preview_native_script(
        script="UPDATE orders SET x=1 WHERE id=1",
    ))

    assert res["rows_affected_estimate"] is None


# ---------------------------------------------------------------------
# preview_native_script — transaction discipline
# ---------------------------------------------------------------------


def test_preview_always_rolls_back_for_select():
    rows = [{"id": 1}]
    c = _make_connector(fetch_responses=[rows])

    _run(c.preview_native_script(script="SELECT * FROM t"))

    conn = c._pool._conn
    assert conn.began is True
    assert conn.rolled_back is True
    assert conn.committed is False


def test_preview_always_rolls_back_for_update():
    c = _make_connector(rowcount_responses=[5])

    _run(c.preview_native_script(
        script="UPDATE t SET x=1 WHERE id=1",
    ))

    conn = c._pool._conn
    assert conn.rolled_back is True
    assert conn.committed is False


# ---------------------------------------------------------------------
# preview_native_script — allowlist enforcement
# ---------------------------------------------------------------------


@pytest.mark.parametrize(
    "script",
    [
        "DROP TABLE orders",
        "TRUNCATE TABLE orders",
        "GRANT SELECT ON orders TO bob",
        "ALTER TABLE orders ADD COLUMN x INT",
        "UPDATE orders SET x=1",                       # no WHERE
        "DELETE FROM orders",                          # no WHERE
        "SELECT 1; DROP TABLE orders;",                # multi-statement
    ],
)
def test_preview_rejects_unsafe_scripts_before_db_call(script: str):
    """Allowlist runs before we open a transaction — no wasted DB
    round-trip on rejected input."""
    c = _make_connector()

    with pytest.raises(NativeScriptError):
        _run(c.preview_native_script(script=script))

    # No transaction opened, no queries hit the DB
    conn = c._pool._conn
    assert conn.began is False
    assert conn._cursor.queries == []


# ---------------------------------------------------------------------
# apply_native_script
# ---------------------------------------------------------------------


def test_apply_select_returns_rows_returned():
    rows = [{"id": 1}, {"id": 2}, {"id": 3}]
    c = _make_connector(fetch_responses=[rows])

    res = _run(c.apply_native_script(script="SELECT * FROM t"))

    assert res["success"] is True
    assert res["statement_type"] == "SELECT"
    assert res["rows_affected"] == 0
    assert res["rows_returned"] == 3


def test_apply_update_returns_rows_affected_and_commits():
    c = _make_connector(rowcount_responses=[12])

    res = _run(c.apply_native_script(
        script="UPDATE orders SET status='x' WHERE id<100",
    ))

    assert res["success"] is True
    assert res["statement_type"] == "UPDATE"
    assert res["target_tables"] == ["orders"]
    assert res["rows_affected"] == 12
    # apply commits — preview rolls back
    assert c._pool._conn.committed is True


def test_apply_revalidates_allowlist_independently_of_preview():
    """Defense in depth — apply doesn't trust the preview's pass."""
    c = _make_connector()

    with pytest.raises(NativeScriptError):
        _run(c.apply_native_script(script="DROP TABLE orders"))


# ---------------------------------------------------------------------
# install_schema_validators
# ---------------------------------------------------------------------


def test_install_schema_validator_accepts_create_index():
    c = _make_connector(rowcount_responses=[0])

    res = _run(c.install_schema_validators(
        script="CREATE INDEX idx_orders_status ON orders(status)",
    ))

    assert res["success"] is True
    assert res["statement_type"] == "CREATE INDEX"


def test_install_schema_validator_accepts_unique_index():
    c = _make_connector(rowcount_responses=[0])

    res = _run(c.install_schema_validators(
        script="CREATE UNIQUE INDEX idx_email ON customers(email)",
    ))

    assert res["success"] is True


@pytest.mark.parametrize(
    "script",
    [
        "CREATE TABLE x (id INT)",
        "DROP TABLE orders",
        "ALTER TABLE orders ADD COLUMN x INT",
        "SELECT 1",
        "UPDATE orders SET x=1 WHERE id=1",
    ],
)
def test_install_schema_validator_rejects_outside_allowlist(script: str):
    c = _make_connector()

    with pytest.raises(NativeScriptError):
        _run(c.install_schema_validators(script=script))

    # Nothing hit the DB
    assert c._pool._conn._cursor.queries == []


# ---------------------------------------------------------------------
# _normalize_rowcount — pure helper
# ---------------------------------------------------------------------


@pytest.mark.parametrize(
    "rc,expected",
    [
        (5, 5),
        (0, 0),
        (-1, None),     # aiomysql sentinel for "unknown"
        (None, None),
        ("12", 12),     # tolerate stringified counts
        ("nope", None),
    ],
)
def test_normalize_rowcount(rc, expected):
    assert _normalize_rowcount(rc) == expected
