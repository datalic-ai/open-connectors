"""Tests for SqlServerPrepNativeMixin.

Mocks aioodbc's pool/connection/cursor so each test runs without an
ODBC driver. Walker logic + allowlist tests live in datalic-db-core
(73 cases).

Refs:
  Companion: datalic-ai/datalic-postgresql#5 (parallel wiring)
             datalic-ai/datalic-db-core#42 (driver fan-out tracking)
  Tracking: P2
"""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from typing import Any, List, Optional

import pytest

from datalic_db_core.prep_native import NativeScriptError
from datalic_sqlserver import SQLServerConnector
from datalic_sqlserver.prep_native import (
    SqlServerPrepNativeMixin,
    _normalize_rowcount,
)


def _run(coro):
    return asyncio.new_event_loop().run_until_complete(coro)


# ---------------------------------------------------------------------
# Stub aioodbc pool / connection / cursor
# ---------------------------------------------------------------------


class _StubCursor:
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

    async def execute(self, query: str, *args):
        self.queries.append(query)

    async def fetchall(self):
        return list(self._fetch_response or [])

    async def close(self):
        self.closed = True


class _StubConn:
    def __init__(self, cursor: _StubCursor):
        self._cursor = cursor
        self.queries: List[str] = []
        self.committed = False
        self.rolled_back = False

    async def execute(self, query: str, *args):
        # Connection-level execute for BEGIN TRANSACTION
        self.queries.append(query)

    async def cursor(self) -> _StubCursor:
        return self._cursor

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
    fetch_response: Optional[List[Any]] = None,
    rowcount: int = -1,
    description: Optional[List[Any]] = None,
) -> SQLServerConnector:
    c = SQLServerConnector({"database": "test", "host": "localhost"})
    cur = _StubCursor(
        fetch_response=fetch_response,
        rowcount=rowcount,
        description=description,
    )
    c._pool = _StubPool(_StubConn(cur))
    return c


# ---------------------------------------------------------------------
# Mixin composition + Protocol fields
# ---------------------------------------------------------------------


def test_connector_composes_prep_native_mixin():
    assert issubclass(SQLServerConnector, SqlServerPrepNativeMixin)


def test_protocol_fields_set():
    c = SQLServerConnector({"database": "test"})
    assert c.script_language == "sql"
    assert c.supports_native_script is True


def test_methods_defined_on_connector():
    c = SQLServerConnector({"database": "test"})
    assert hasattr(c, "preview_native_script")
    assert hasattr(c, "apply_native_script")
    assert hasattr(c, "install_schema_validators")


# ---------------------------------------------------------------------
# preview_native_script — happy paths
# ---------------------------------------------------------------------


def test_preview_select_returns_sample_rows():
    rows = [(i, f"row{i}") for i in range(5)]
    description = [("id",), ("name",)]
    c = _make_connector(fetch_response=rows, description=description)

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
    rows = [(i,) for i in range(50)]
    description = [("id",)]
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


def test_preview_delete_captures_rows_affected():
    c = _make_connector(rowcount=3)

    res = _run(c.preview_native_script(
        script="DELETE FROM orders WHERE created_at < '2020-01-01'",
    ))

    assert res["statement_type"] == "DELETE"
    assert res["rows_affected_estimate"] == 3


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
    c = _make_connector(fetch_response=rows, description=[("x",)])

    _run(c.preview_native_script(script="SELECT * FROM t"))

    conn = c._pool._conn
    assert "BEGIN TRANSACTION" in conn.queries
    assert conn.rolled_back is True
    assert conn.committed is False


def test_preview_always_rolls_back_for_update():
    c = _make_connector(rowcount=5)

    _run(c.preview_native_script(
        script="UPDATE t SET x=1 WHERE id=1",
    ))

    conn = c._pool._conn
    assert "BEGIN TRANSACTION" in conn.queries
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
        "ALTER TABLE orders ADD x INT",
        "UPDATE orders SET x=1",                   # no WHERE
        "DELETE FROM orders",                      # no WHERE
        "SELECT 1; DROP TABLE orders;",            # multi-statement
    ],
)
def test_preview_rejects_unsafe_scripts_before_db_call(script: str):
    c = _make_connector()

    with pytest.raises(NativeScriptError):
        _run(c.preview_native_script(script=script))

    # No queries hit the DB — not even BEGIN TRANSACTION
    conn = c._pool._conn
    assert conn.queries == []
    assert conn._cursor.queries == []


# ---------------------------------------------------------------------
# apply_native_script
# ---------------------------------------------------------------------


def test_apply_select_returns_rows_returned():
    rows = [(1,), (2,), (3,)]
    c = _make_connector(fetch_response=rows, description=[("x",)])

    res = _run(c.apply_native_script(script="SELECT * FROM t"))

    assert res["success"] is True
    assert res["statement_type"] == "SELECT"
    assert res["rows_affected"] == 0
    assert res["rows_returned"] == 3


def test_apply_update_returns_rows_affected_and_commits():
    c = _make_connector(rowcount=12)

    res = _run(c.apply_native_script(
        script="UPDATE orders SET status='x' WHERE id<100",
    ))

    assert res["success"] is True
    assert res["statement_type"] == "UPDATE"
    assert res["target_tables"] == ["orders"]
    assert res["rows_affected"] == 12
    assert c._pool._conn.committed is True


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
    assert c._pool._conn.committed is True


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
        "ALTER TABLE orders ADD x INT",
        "SELECT 1",
        "UPDATE orders SET x=1 WHERE id=1",
    ],
)
def test_install_schema_validator_rejects_outside_allowlist(script: str):
    c = _make_connector()

    with pytest.raises(NativeScriptError):
        _run(c.install_schema_validators(script=script))

    assert c._pool._conn._cursor.queries == []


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
