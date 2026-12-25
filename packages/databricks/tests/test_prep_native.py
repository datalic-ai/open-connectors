"""Tests for DatabricksPrepNativeMixin.

Databricks-specific behavior:

  - SELECT preview = run + sample (no transactional shape needed).
  - DML preview = EXPLAIN only + a note explaining that Databricks
    doesn't support transactional rollback. The actual change happens
    on apply (Delta time-travel + host snapshot/undo provide safety).

Refs:
  Companion: datalic-ai/datalic-postgresql#5 (parallel wiring)
             datalic-ai/datalic-db-core#42 (driver fan-out tracking)
  Tracking: P2
"""

from __future__ import annotations

import asyncio
from typing import Any, List, Optional

import pytest

from datalic_db_core.prep_native import NativeScriptError
from datalic_databricks import DatabricksConnector
from datalic_databricks.prep_native import (
    DatabricksPrepNativeMixin,
    _normalize_rowcount,
)


def _run(coro):
    return asyncio.new_event_loop().run_until_complete(coro)


# ---------------------------------------------------------------------
# Stub databricks-sql-connector cursor / connection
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

    def execute(self, query: str, *args):
        self.queries.append(query)

    def fetchall(self):
        return list(self._fetch_response or [])

    def close(self):
        self.closed = True


class _StubConn:
    def __init__(self, cursor: _StubCursor):
        self._cursor = cursor

    def cursor(self) -> _StubCursor:
        return self._cursor


def _make_connector(
    *,
    fetch_response: Optional[List[Any]] = None,
    rowcount: int = -1,
    description: Optional[List[Any]] = None,
) -> DatabricksConnector:
    c = DatabricksConnector({
        "server_hostname": "x.cloud.databricks.com",
        "http_path": "/sql/1.0/x",
        "access_token": "tok",
    })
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
    assert issubclass(DatabricksConnector, DatabricksPrepNativeMixin)


def test_protocol_fields_set():
    c = DatabricksConnector({
        "server_hostname": "x.cloud.databricks.com",
        "http_path": "/sql/1.0/x",
    })
    assert c.script_language == "sql"
    assert c.supports_native_script is True


def test_methods_defined_on_connector():
    c = DatabricksConnector({
        "server_hostname": "x.cloud.databricks.com",
        "http_path": "/sql/1.0/x",
    })
    assert hasattr(c, "preview_native_script")
    assert hasattr(c, "apply_native_script")
    assert hasattr(c, "install_schema_validators")


# ---------------------------------------------------------------------
# preview_native_script — SELECT runs directly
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
    assert len(res["sample_rows"]) == 5
    assert res["sample_rows"][0] == {"id": 0, "name": "row0"}
    # No transaction, no EXPLAIN — just the SELECT itself
    queries = [q.strip().upper() for q in c._conn._cursor.queries]
    assert not any(q.startswith("EXPLAIN") for q in queries)
    assert not any(q.startswith("BEGIN") for q in queries)


def test_preview_select_truncates_sample_at_10_rows():
    rows = [(i,) for i in range(50)]
    description = [("id",)]
    c = _make_connector(fetch_response=rows, description=description)

    res = _run(c.preview_native_script(script="SELECT * FROM orders"))

    assert len(res["sample_rows"]) == 10
    assert any("truncated" in n for n in res["notes"])


# ---------------------------------------------------------------------
# preview_native_script — DML uses EXPLAIN, not transactional rollback
# ---------------------------------------------------------------------


def test_preview_update_runs_explain_not_the_dml():
    """Databricks doesn't support transactional rollback for DML.
    The mixin runs EXPLAIN instead of the actual UPDATE so no data
    changes during preview."""
    explain_output = [("== Physical Plan ==",), ("UpdateCommand orders",)]
    c = _make_connector(fetch_response=explain_output)

    res = _run(c.preview_native_script(
        script="UPDATE orders SET status='archived' WHERE id < 100",
    ))

    assert res["statement_type"] == "UPDATE"
    queries = c._conn._cursor.queries
    # The only query was EXPLAIN, not a bare UPDATE
    assert len(queries) == 1
    assert queries[0].upper().startswith("EXPLAIN")
    assert "UPDATE" in queries[0].upper()
    # rows_affected_estimate is unset since EXPLAIN doesn't give a
    # reliable count
    assert res["rows_affected_estimate"] is None
    # The note explains why
    assert any(
        "transactional rollback" in n.lower()
        or "EXPLAIN" in n
        for n in res["notes"]
    )


def test_preview_delete_runs_explain():
    c = _make_connector(fetch_response=[("== Physical Plan ==",)])

    res = _run(c.preview_native_script(
        script="DELETE FROM orders WHERE created_at < '2020-01-01'",
    ))

    assert res["statement_type"] == "DELETE"
    queries = c._conn._cursor.queries
    assert len(queries) == 1
    assert queries[0].upper().startswith("EXPLAIN")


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

    # No queries hit the DB — not even EXPLAIN
    assert c._conn._cursor.queries == []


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


def test_apply_update_returns_rows_affected():
    c = _make_connector(rowcount=12)

    res = _run(c.apply_native_script(
        script="UPDATE orders SET status='x' WHERE id<100",
    ))

    assert res["success"] is True
    assert res["rows_affected"] == 12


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
