"""Tests for DuckDBPrepNativeMixin.

DuckDB is in-process and trivial to spin up, so these tests use a
real ``:memory:`` connection rather than stubbing — closer to how the
mixin actually behaves in production. Walker logic + allowlist tests
live in datalic-db-core (73 cases). These tests focus on the
DuckDB-specific delegation:

  - Mixin is composed onto DuckDBConnector and Protocol fields surface
  - preview_native_script:
      * runs inside a transaction we ALWAYS roll back (verify by
        re-querying the table after preview — the change is gone)
      * forwards SELECT row samples (capped at 10)
      * captures rows-affected from DuckDB's ``Count`` relation on
        UPDATE / DELETE / INSERT
      * raises NativeScriptError on disallowed scripts BEFORE the
        BEGIN — no DB round-trip wasted on rejected input
  - apply_native_script:
      * re-validates from scratch (defense in depth)
      * SELECT path returns rows_returned
      * UPDATE / DELETE path returns rows_affected and the change
        actually persists
  - install_schema_validators:
      * accepts CREATE [UNIQUE] INDEX
      * rejects everything outside the validator allowlist

Refs:
  Companion: datalic-ai/datalic-db-core (sqlglot allowlist walker)
  Tracking: P2
"""

from __future__ import annotations

import asyncio

import pytest

from datalic_db_core.prep_native import NativeScriptError
from datalic_duckdb import DuckDBConnector
from datalic_duckdb.prep_native import (
    DuckDBPrepNativeMixin,
    _extract_dml_rowcount,
)


def _run(coro):
    return asyncio.new_event_loop().run_until_complete(coro)


# ---------------------------------------------------------------------
# Real :memory: connector + seed data
# ---------------------------------------------------------------------


def _make_connector_with_orders(rows: int = 100) -> DuckDBConnector:
    """Spin up a :memory: DuckDB connector seeded with an `orders`
    table containing `rows` rows."""
    c = DuckDBConnector({"path": ":memory:", "schema": "main"})
    _run(c.connect())
    # Seed with a deterministic dataset
    c._conn.execute(
        "CREATE TABLE orders ("
        "  id INTEGER, "
        "  status VARCHAR, "
        "  total DECIMAL(10,2)"
        ")"
    )
    for i in range(rows):
        c._conn.execute(
            "INSERT INTO orders VALUES (?, ?, ?)",
            [i, "pending", 100.00 + i],
        )
    return c


# ---------------------------------------------------------------------
# Mixin composition + Protocol fields
# ---------------------------------------------------------------------


def test_connector_composes_prep_native_mixin():
    assert issubclass(DuckDBConnector, DuckDBPrepNativeMixin)


def test_protocol_fields_set():
    c = DuckDBConnector({"path": ":memory:"})
    assert c.script_language == "sql"
    assert c.supports_native_script is True


def test_methods_defined_on_connector():
    c = DuckDBConnector({"path": ":memory:"})
    assert hasattr(c, "preview_native_script")
    assert hasattr(c, "apply_native_script")
    assert hasattr(c, "install_schema_validators")


# ---------------------------------------------------------------------
# preview_native_script — happy paths
# ---------------------------------------------------------------------


def test_preview_select_returns_sample_rows():
    c = _make_connector_with_orders(rows=5)

    res = _run(c.preview_native_script(
        script="SELECT * FROM orders WHERE total > 100",
    ))

    assert res["statement_type"] == "SELECT"
    assert res["target_tables"] == ["orders"]
    assert res["rows_affected_estimate"] is None
    assert len(res["sample_rows"]) == 4  # rows 1..4 have total > 100
    assert res["sample_rows"][0]["status"] == "pending"
    assert res["language"] == "sql"


def test_preview_select_truncates_sample_at_10_rows():
    c = _make_connector_with_orders(rows=50)

    res = _run(c.preview_native_script(script="SELECT * FROM orders"))

    assert len(res["sample_rows"]) == 10
    assert any("truncated" in n for n in res["notes"])


def test_preview_update_captures_rows_affected_from_count_relation():
    c = _make_connector_with_orders(rows=100)

    res = _run(c.preview_native_script(
        script="UPDATE orders SET status='archived' WHERE id < 42",
    ))

    assert res["statement_type"] == "UPDATE"
    assert res["target_tables"] == ["orders"]
    assert res["has_where_clause"] is True
    assert res["rows_affected_estimate"] == 42
    assert res["sample_rows"] == []


def test_preview_delete_captures_rows_affected():
    c = _make_connector_with_orders(rows=100)

    res = _run(c.preview_native_script(
        script="DELETE FROM orders WHERE id < 3",
    ))

    assert res["statement_type"] == "DELETE"
    assert res["rows_affected_estimate"] == 3


def test_preview_insert_captures_rows_affected():
    c = _make_connector_with_orders(rows=10)

    res = _run(c.preview_native_script(
        script="INSERT INTO orders VALUES (999, 'new', 50.00)",
    ))

    assert res["statement_type"] == "INSERT"
    assert res["rows_affected_estimate"] == 1


# ---------------------------------------------------------------------
# preview_native_script — rollback discipline (real verification)
# ---------------------------------------------------------------------


def test_preview_actually_rolls_back_for_update():
    """Verify by re-querying after preview — the UPDATE is gone."""
    c = _make_connector_with_orders(rows=10)

    _run(c.preview_native_script(
        script="UPDATE orders SET status='archived' WHERE id < 5",
    ))

    # Re-query: status should still be 'pending' for all rows
    rows = c._conn.execute(
        "SELECT COUNT(*) FROM orders WHERE status='archived'"
    ).fetchone()
    assert rows[0] == 0


def test_preview_actually_rolls_back_for_delete():
    c = _make_connector_with_orders(rows=10)

    _run(c.preview_native_script(
        script="DELETE FROM orders WHERE id < 5",
    ))

    rows = c._conn.execute("SELECT COUNT(*) FROM orders").fetchone()
    assert rows[0] == 10  # all rows still present


# ---------------------------------------------------------------------
# preview_native_script — allowlist enforcement
# ---------------------------------------------------------------------


@pytest.mark.parametrize(
    "script",
    [
        "DROP TABLE orders",
        "ALTER TABLE orders ADD COLUMN x INT",
        "UPDATE orders SET status='x'",                # no WHERE
        "DELETE FROM orders",                          # no WHERE
        "SELECT 1; DROP TABLE orders;",                # multi-statement
    ],
)
def test_preview_rejects_unsafe_scripts_before_db_call(script: str):
    """Allowlist runs before BEGIN — no wasted DB round-trip on
    rejected input. We verify by checking the table is intact after
    the rejection (the script never ran)."""
    c = _make_connector_with_orders(rows=10)

    with pytest.raises(NativeScriptError):
        _run(c.preview_native_script(script=script))

    # Table is still there with all rows
    rows = c._conn.execute("SELECT COUNT(*) FROM orders").fetchone()
    assert rows[0] == 10


# ---------------------------------------------------------------------
# apply_native_script
# ---------------------------------------------------------------------


def test_apply_select_returns_rows_returned():
    c = _make_connector_with_orders(rows=5)

    res = _run(c.apply_native_script(script="SELECT * FROM orders"))

    assert res["success"] is True
    assert res["statement_type"] == "SELECT"
    assert res["rows_affected"] == 0
    assert res["rows_returned"] == 5


def test_apply_update_persists_change_and_returns_rows_affected():
    c = _make_connector_with_orders(rows=10)

    res = _run(c.apply_native_script(
        script="UPDATE orders SET status='archived' WHERE id < 4",
    ))

    assert res["success"] is True
    assert res["statement_type"] == "UPDATE"
    assert res["target_tables"] == ["orders"]
    assert res["rows_affected"] == 4

    # Verify it actually persisted (apply is the real deal)
    rows = c._conn.execute(
        "SELECT COUNT(*) FROM orders WHERE status='archived'"
    ).fetchone()
    assert rows[0] == 4


def test_apply_revalidates_allowlist_independently_of_preview():
    """Defense in depth — apply doesn't trust the preview's pass."""
    c = _make_connector_with_orders(rows=5)

    with pytest.raises(NativeScriptError):
        _run(c.apply_native_script(script="DROP TABLE orders"))


# ---------------------------------------------------------------------
# install_schema_validators
# ---------------------------------------------------------------------


def test_install_schema_validator_accepts_create_index():
    c = _make_connector_with_orders(rows=5)

    res = _run(c.install_schema_validators(
        script="CREATE INDEX idx_orders_status ON orders(status)",
    ))

    assert res["success"] is True
    assert res["statement_type"] == "CREATE INDEX"


def test_install_schema_validator_accepts_unique_index():
    c = _make_connector_with_orders(rows=0)
    c._conn.execute("CREATE TABLE customers (email VARCHAR)")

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
        "UPDATE orders SET status='x' WHERE id=1",
    ],
)
def test_install_schema_validator_rejects_outside_allowlist(script: str):
    c = _make_connector_with_orders(rows=5)

    with pytest.raises(NativeScriptError):
        _run(c.install_schema_validators(script=script))


# ---------------------------------------------------------------------
# _extract_dml_rowcount — pure helper (stub the cursor)
# ---------------------------------------------------------------------


class _FakeCur:
    def __init__(self, description, row):
        self.description = description
        self._row = row

    def fetchone(self):
        return self._row


def test_extract_dml_rowcount_returns_count_for_dml():
    cur = _FakeCur(description=[("Count", "BIGINT")], row=(42,))
    assert _extract_dml_rowcount(cur) == 42


def test_extract_dml_rowcount_returns_none_when_no_description():
    cur = _FakeCur(description=None, row=None)
    assert _extract_dml_rowcount(cur) is None


def test_extract_dml_rowcount_returns_none_when_no_row():
    cur = _FakeCur(description=[("Count", "BIGINT")], row=None)
    assert _extract_dml_rowcount(cur) is None
