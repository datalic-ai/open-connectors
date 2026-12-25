"""Tests for SnowflakePrepNativeMixin.

Mocks the synchronous Snowflake cursor so each test runs without a
real warehouse. Walker logic + allowlist tests live in
datalic-db-core (73 cases). These tests focus on the Snowflake-
specific delegation:

  - Mixin composed onto SnowflakeConnector + Protocol fields surface
  - preview_native_script:
      * runs inside BEGIN…ROLLBACK (we always roll back)
      * forwards SELECT row samples (capped at 10)
      * captures rows-affected from cursor.rowcount
      * raises NativeScriptError on disallowed scripts BEFORE BEGIN
  - apply_native_script:
      * re-validates from scratch (defense in depth)
      * SELECT path returns rows_returned
      * UPDATE / DELETE / INSERT path commits and returns rows_affected
  - install_schema_validators:
      * accepts CREATE [UNIQUE] INDEX
      * rejects everything outside the validator allowlist

Refs:
  Companion: datalic-ai/datalic-db-core (sqlglot allowlist walker)
  Tracking: P2 / db-core#42
"""

from __future__ import annotations

import asyncio
from typing import Any, List, Optional

import pytest

from datalic_db_core.prep_native import NativeScriptError
from datalic_snowflake import SnowflakeConnector
from datalic_snowflake.prep_native import (
    SnowflakePrepNativeMixin,
    _normalize_rowcount,
)


def _run(coro):
    return asyncio.new_event_loop().run_until_complete(coro)


# ---------------------------------------------------------------------
# Stub Snowflake cursor / connection
# ---------------------------------------------------------------------


class _StubCursor:
    """Sync Snowflake-cursor stub."""

    def __init__(
        self,
        *,
        fetch_response: Optional[List[Any]] = None,
        rowcount: int = -1,
        description: Optional[List[Any]] = None,
    ):
        self._fetch_response = fetch_response
        self.rowcount = rowcount
        self.description = description
        self.queries: List[str] = []
        self.closed = False

    def execute(self, query: str, *args, **kwargs) -> "_StubCursor":
        self.queries.append(query)
        return self

    def fetchall(self):
        return list(self._fetch_response or [])

    def close(self):
        self.closed = True


class _StubConn:
    def __init__(self, cursor: _StubCursor):
        self._cursor = cursor
        self.committed = False
        self.rolled_back = False

    def cursor(self) -> _StubCursor:
        return self._cursor

    def commit(self):
        self.committed = True

    def rollback(self):
        self.rolled_back = True


def _make_connector(
    *,
    fetch_response: Optional[List[Any]] = None,
    rowcount: int = -1,
    description: Optional[List[Any]] = None,
) -> SnowflakeConnector:
    c = SnowflakeConnector({"account": "x", "user": "u", "database": "d"})
    cur = _StubCursor(
        fetch_response=fetch_response,
        rowcount=rowcount,
        description=description,
    )
    c._conn = _StubConn(cur)
    return c


# ---------------------------------------------------------------------
# Mixin composition + Protocol fields
# ---------------------------------------------------------------------


def test_connector_composes_prep_native_mixin():
    assert issubclass(SnowflakeConnector, SnowflakePrepNativeMixin)


def test_protocol_fields_set():
    c = SnowflakeConnector({"account": "x", "user": "u", "database": "d"})
    assert c.script_language == "sql"
    assert c.supports_native_script is True


def test_methods_defined_on_connector():
    c = SnowflakeConnector({"account": "x", "user": "u", "database": "d"})
    assert hasattr(c, "preview_native_script")
    assert hasattr(c, "apply_native_script")
    assert hasattr(c, "install_schema_validators")


# ---------------------------------------------------------------------
# preview_native_script — happy paths
# ---------------------------------------------------------------------


def test_preview_select_returns_sample_rows():
    rows = [(i, f"row{i}") for i in range(5)]
    description = [("ID", None), ("NAME", None)]
    c = _make_connector(fetch_response=rows, description=description)

    res = _run(c.preview_native_script(
        script="SELECT * FROM orders WHERE total > 100",
    ))

    assert res["statement_type"] == "SELECT"
    assert res["target_tables"] == ["orders"]
    assert res["rows_affected_estimate"] is None
    assert len(res["sample_rows"]) == 5
    assert res["sample_rows"][0] == {"ID": 0, "NAME": "row0"}
    assert res["language"] == "sql"


def test_preview_select_truncates_sample_at_10_rows():
    rows = [(i,) for i in range(50)]
    description = [("ID", None)]
    c = _make_connector(fetch_response=rows, description=description)

    res = _run(c.preview_native_script(script="SELECT * FROM orders"))

    assert len(res["sample_rows"]) == 10
    assert any("truncated" in n for n in res["notes"])


def test_preview_update_captures_rows_affected_from_rowcount():
    c = _make_connector(rowcount=42)

    res = _run(c.preview_native_script(
        script="UPDATE orders SET status='archived' WHERE id < 100",
    ))

    assert res["statement_type"] == "UPDATE"
    assert res["target_tables"] == ["orders"]
    assert res["has_where_clause"] is True
    assert res["rows_affected_estimate"] == 42
    assert res["sample_rows"] == []


def test_preview_delete_captures_rows_affected():
    c = _make_connector(rowcount=3)

    res = _run(c.preview_native_script(
        script="DELETE FROM orders WHERE created_at < '2020-01-01'",
    ))

    assert res["statement_type"] == "DELETE"
    assert res["rows_affected_estimate"] == 3


def test_preview_insert_captures_rows_affected():
    c = _make_connector(rowcount=7)

    res = _run(c.preview_native_script(
        script="INSERT INTO archive (id, payload) VALUES (1, 'x')",
    ))

    assert res["statement_type"] == "INSERT"
    assert res["rows_affected_estimate"] == 7


def test_preview_treats_negative_rowcount_as_unknown():
    c = _make_connector(rowcount=-1)

    res = _run(c.preview_native_script(
        script="UPDATE orders SET x=1 WHERE id=1",
    ))

    assert res["rows_affected_estimate"] is None


# ---------------------------------------------------------------------
# preview_native_script — transaction discipline
# ---------------------------------------------------------------------


def test_preview_always_rolls_back_for_select():
    rows = [(1,)]
    c = _make_connector(fetch_response=rows, description=[("X", None)])

    _run(c.preview_native_script(script="SELECT * FROM t"))

    queries = [q.strip().upper() for q in c._conn._cursor.queries]
    assert any(q == "BEGIN" for q in queries)
    assert any(q == "ROLLBACK" for q in queries)
    assert not c._conn.committed


def test_preview_always_rolls_back_for_update():
    c = _make_connector(rowcount=5)

    _run(c.preview_native_script(
        script="UPDATE t SET x=1 WHERE id=1",
    ))

    queries = [q.strip().upper() for q in c._conn._cursor.queries]
    assert "BEGIN" in queries
    assert "ROLLBACK" in queries
    assert not c._conn.committed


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
    c = _make_connector()

    with pytest.raises(NativeScriptError):
        _run(c.preview_native_script(script=script))

    # No queries hit the DB — not even BEGIN
    assert c._conn._cursor.queries == []


# ---------------------------------------------------------------------
# apply_native_script
# ---------------------------------------------------------------------


def test_apply_select_returns_rows_returned():
    rows = [(1,), (2,), (3,)]
    c = _make_connector(fetch_response=rows, description=[("X", None)])

    res = _run(c.apply_native_script(script="SELECT * FROM t"))

    assert res["success"] is True
    assert res["statement_type"] == "SELECT"
    assert res["rows_affected"] == 0
    assert res["rows_returned"] == 3
    # SELECT doesn't commit
    assert c._conn.committed is False


def test_apply_update_returns_rows_affected_and_commits():
    c = _make_connector(rowcount=12)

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
    c = _make_connector()

    res = _run(c.install_schema_validators(
        script="CREATE INDEX idx_orders_status ON orders(status)",
    ))

    assert res["success"] is True
    assert res["statement_type"] == "CREATE INDEX"
    assert c._conn.committed is True


def test_install_schema_validator_accepts_unique_index():
    c = _make_connector()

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

    assert c._conn._cursor.queries == []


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
