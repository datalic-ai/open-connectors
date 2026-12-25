"""Tests for SqlitePrepNativeMixin.

Mocks aiosqlite's connection/cursor so each test runs without
touching disk. Walker logic + allowlist tests live in datalic-db-core
(73 cases). These tests focus on the SQLite-specific delegation:

  - Mixin is composed onto SQLiteConnector and Protocol fields surface
  - preview_native_script:
      * runs inside a SAVEPOINT we ALWAYS roll back
      * forwards SELECT row samples (capped at 10)
      * captures rows-affected from cursor.rowcount on UPDATE / DELETE
      * raises NativeScriptError on disallowed scripts BEFORE opening
        the savepoint — no DB round-trip wasted on rejected input
  - apply_native_script:
      * re-validates from scratch (defense in depth)
      * SELECT path returns rows_returned
      * UPDATE / DELETE path returns rows_affected
  - install_schema_validators:
      * accepts CREATE [UNIQUE] INDEX
      * rejects everything outside the validator allowlist

Refs:
  Companion: datalic-ai/datalic-db-core (sqlglot allowlist walker)
  Tracking: P2
"""

from __future__ import annotations

import asyncio
from typing import Any, List, Optional

import pytest

from datalic_db_core.prep_native import NativeScriptError
from datalic_sqlite import SQLiteConnector
from datalic_sqlite.prep_native import (
    SqlitePrepNativeMixin,
    _normalize_rowcount,
)


def _run(coro):
    return asyncio.new_event_loop().run_until_complete(coro)


# ---------------------------------------------------------------------
# Stub aiosqlite connection / cursor
# ---------------------------------------------------------------------


class _StubCursor:
    def __init__(
        self,
        *,
        fetch_response: Optional[List[Any]] = None,
        rowcount: int = -1,
    ):
        self._fetch_response = fetch_response
        self.rowcount = rowcount
        self.closed = False

    async def fetchall(self):
        return list(self._fetch_response or [])

    async def close(self):
        self.closed = True


class _StubConn:
    """aiosqlite.Connection stub. Records every executed query and
    returns canned cursors keyed by call order."""

    def __init__(
        self,
        *,
        cursors: Optional[List[_StubCursor]] = None,
    ):
        # Real script execution returns these in order; SAVEPOINT /
        # ROLLBACK / RELEASE / COMMIT statements get a default empty
        # cursor.
        self._cursors = list(cursors or [])
        self.queries: List[str] = []
        self.committed = False

    async def execute(self, query: str, *params) -> _StubCursor:
        self.queries.append(query)
        # Pop a queued cursor for the data-bearing call; otherwise
        # return a fresh empty stub for SAVEPOINT/ROLLBACK/RELEASE.
        # Heuristic: SAVEPOINT/ROLLBACK/RELEASE are tx-control,
        # everything else gets a real cursor.
        upper = query.strip().upper()
        if upper.startswith(("SAVEPOINT", "ROLLBACK", "RELEASE")):
            return _StubCursor()
        if self._cursors:
            return self._cursors.pop(0)
        return _StubCursor()

    async def commit(self):
        self.committed = True


def _make_connector(
    *,
    cursors: Optional[List[_StubCursor]] = None,
) -> SQLiteConnector:
    c = SQLiteConnector({"database": ":memory:"})
    c._conn = _StubConn(cursors=cursors)
    return c


# ---------------------------------------------------------------------
# Mixin composition + Protocol fields
# ---------------------------------------------------------------------


def test_connector_composes_prep_native_mixin():
    assert issubclass(SQLiteConnector, SqlitePrepNativeMixin)


def test_protocol_fields_set():
    c = SQLiteConnector({"database": ":memory:"})
    assert c.script_language == "sql"
    assert c.supports_native_script is True


def test_methods_defined_on_connector():
    c = SQLiteConnector({"database": ":memory:"})
    assert hasattr(c, "preview_native_script")
    assert hasattr(c, "apply_native_script")
    assert hasattr(c, "install_schema_validators")


# ---------------------------------------------------------------------
# preview_native_script — happy paths
# ---------------------------------------------------------------------


def test_preview_select_returns_sample_rows():
    rows = [{"id": i, "name": f"row{i}"} for i in range(5)]
    c = _make_connector(cursors=[_StubCursor(fetch_response=rows)])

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
    c = _make_connector(cursors=[_StubCursor(fetch_response=rows)])

    res = _run(c.preview_native_script(script="SELECT * FROM orders"))

    assert len(res["sample_rows"]) == 10
    assert any("truncated" in n for n in res["notes"])


def test_preview_update_captures_rows_affected_from_rowcount():
    c = _make_connector(cursors=[_StubCursor(rowcount=42)])

    res = _run(c.preview_native_script(
        script="UPDATE orders SET status='archived' WHERE id < 100",
    ))

    assert res["statement_type"] == "UPDATE"
    assert res["target_tables"] == ["orders"]
    assert res["has_where_clause"] is True
    assert res["rows_affected_estimate"] == 42
    assert res["sample_rows"] == []


def test_preview_delete_captures_rows_affected():
    c = _make_connector(cursors=[_StubCursor(rowcount=3)])

    res = _run(c.preview_native_script(
        script="DELETE FROM orders WHERE created_at < '2020-01-01'",
    ))

    assert res["statement_type"] == "DELETE"
    assert res["rows_affected_estimate"] == 3


def test_preview_treats_negative_rowcount_as_unknown():
    """sqlite3 returns -1 when rowcount isn't applicable; surface as None."""
    c = _make_connector(cursors=[_StubCursor(rowcount=-1)])

    res = _run(c.preview_native_script(
        script="UPDATE orders SET x=1 WHERE id=1",
    ))

    assert res["rows_affected_estimate"] is None


# ---------------------------------------------------------------------
# preview_native_script — savepoint discipline
# ---------------------------------------------------------------------


def test_preview_always_rolls_back_savepoint_for_select():
    rows = [{"id": 1}]
    c = _make_connector(cursors=[_StubCursor(fetch_response=rows)])

    _run(c.preview_native_script(script="SELECT * FROM t"))

    queries = [q.strip().upper() for q in c._conn.queries]
    # Must SAVEPOINT before the script and ROLLBACK / RELEASE after
    assert any(q.startswith("SAVEPOINT") for q in queries)
    assert any(q.startswith("ROLLBACK TO SAVEPOINT") for q in queries)
    assert any(q.startswith("RELEASE SAVEPOINT") for q in queries)
    # No COMMIT
    assert not c._conn.committed


def test_preview_always_rolls_back_savepoint_for_update():
    c = _make_connector(cursors=[_StubCursor(rowcount=5)])

    _run(c.preview_native_script(
        script="UPDATE t SET x=1 WHERE id=1",
    ))

    queries = [q.strip().upper() for q in c._conn.queries]
    assert any(q.startswith("ROLLBACK TO SAVEPOINT") for q in queries)
    assert not c._conn.committed


# ---------------------------------------------------------------------
# preview_native_script — allowlist enforcement
# ---------------------------------------------------------------------


@pytest.mark.parametrize(
    "script",
    [
        "DROP TABLE orders",
        "ALTER TABLE orders ADD COLUMN x INT",
        "UPDATE orders SET x=1",                       # no WHERE
        "DELETE FROM orders",                          # no WHERE
        "SELECT 1; DROP TABLE orders;",                # multi-statement
    ],
)
def test_preview_rejects_unsafe_scripts_before_db_call(script: str):
    """Allowlist runs before we open a savepoint — no wasted DB
    round-trip on rejected input."""
    c = _make_connector()

    with pytest.raises(NativeScriptError):
        _run(c.preview_native_script(script=script))

    # No queries hit the DB — not even SAVEPOINT
    assert c._conn.queries == []


# ---------------------------------------------------------------------
# apply_native_script
# ---------------------------------------------------------------------


def test_apply_select_returns_rows_returned():
    rows = [{"id": 1}, {"id": 2}, {"id": 3}]
    c = _make_connector(cursors=[_StubCursor(fetch_response=rows)])

    res = _run(c.apply_native_script(script="SELECT * FROM t"))

    assert res["success"] is True
    assert res["statement_type"] == "SELECT"
    assert res["rows_affected"] == 0
    assert res["rows_returned"] == 3


def test_apply_update_returns_rows_affected_and_commits():
    c = _make_connector(cursors=[_StubCursor(rowcount=12)])

    res = _run(c.apply_native_script(
        script="UPDATE orders SET status='x' WHERE id<100",
    ))

    assert res["success"] is True
    assert res["statement_type"] == "UPDATE"
    assert res["target_tables"] == ["orders"]
    assert res["rows_affected"] == 12
    assert c._conn.committed is True


def test_apply_revalidates_allowlist_independently_of_preview():
    c = _make_connector()

    with pytest.raises(NativeScriptError):
        _run(c.apply_native_script(script="DROP TABLE orders"))


# ---------------------------------------------------------------------
# install_schema_validators
# ---------------------------------------------------------------------


def test_install_schema_validator_accepts_create_index():
    c = _make_connector(cursors=[_StubCursor()])

    res = _run(c.install_schema_validators(
        script="CREATE INDEX idx_orders_status ON orders(status)",
    ))

    assert res["success"] is True
    assert res["statement_type"] == "CREATE INDEX"
    assert c._conn.committed is True


def test_install_schema_validator_accepts_unique_index():
    c = _make_connector(cursors=[_StubCursor()])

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

    assert c._conn.queries == []


# ---------------------------------------------------------------------
# _normalize_rowcount — pure helper
# ---------------------------------------------------------------------


@pytest.mark.parametrize(
    "rc,expected",
    [
        (5, 5),
        (0, 0),
        (-1, None),
        (None, None),
        ("12", 12),
        ("nope", None),
    ],
)
def test_normalize_rowcount(rc, expected):
    assert _normalize_rowcount(rc) == expected
