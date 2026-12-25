"""Tests for SQLiteConnector.analyze_column — mixed in from
BaseSQLColumnStatsMixin with SQLite-specific overrides:

  _stddev_expression → NULL (SQLite core has no STDDEV)
  _get_columns       → PRAGMA table_info (no information_schema)
  _get_schema        → 'main'

Tests run against real in-memory SQLite — no stubbing.
"""

from __future__ import annotations

import asyncio

import pytest

from datalic_sqlite import SQLiteConnector


def _run(coro):
    return asyncio.new_event_loop().run_until_complete(coro)


@pytest.fixture
def connector():
    c = SQLiteConnector({"path": ":memory:"})
    _run(c.connect())
    # Seed a small dataset
    _run(c._execute_stats_query("""
        CREATE TABLE orders (
            id INTEGER PRIMARY KEY,
            status TEXT,
            amount REAL,
            created_at TEXT
        )
    """))
    rows = [
        (1, "delivered", 9.99, "2026-01-01"),
        (2, "delivered", 19.99, "2026-01-02"),
        (3, "delivered", 29.99, "2026-01-03"),
        (4, "shipped", 14.99, "2026-01-04"),
        (5, "shipped", 24.99, "2026-01-05"),
        (6, "pending", 49.99, "2026-01-06"),
        (7, "cancelled", 99.99, "2026-01-07"),
        (8, "delivered", None, "2026-01-08"),
        (9, "delivered", 4.99, "2026-01-09"),
        (10, None, 59.99, "2026-01-10"),
    ]
    for r in rows:
        _run(c._execute_stats_query(
            "INSERT INTO orders VALUES (?, ?, ?, ?)", list(r)
        ))
    yield c
    _run(c.disconnect())


def test_inherits_mixin():
    from datalic_db_core.sql_column_stats import BaseSQLColumnStatsMixin
    assert issubclass(SQLiteConnector, BaseSQLColumnStatsMixin)


def test_numeric_envelope_no_stddev_because_sqlite_has_none(connector):
    """Core SQLite has no STDDEV; connector overrides _stddev_expression
    to return NULL. Envelope reports stddev=None — honest about the
    missing capability rather than a broken query."""
    env = _run(
        connector.analyze_column(table="orders", column="amount", top_n=5)
    )
    assert env["row_count"] == 10
    assert env["non_null_count"] == 9
    assert env["null_count"] == 1
    assert env["inferred_type"] == "numeric"
    assert env["mean"] is not None  # AVG works
    assert env["stddev"] is None    # SQLite doesn't support STDDEV
    # min/max populated
    assert env["min"] is not None
    assert env["max"] is not None


def test_categorical_real_sqlite(connector):
    env = _run(
        connector.analyze_column(table="orders", column="status", top_n=10)
    )
    assert env["row_count"] == 10
    assert env["non_null_count"] == 9
    assert env["distinct_count"] == 4
    assert env["inferred_type"] == "string"
    assert env["mean"] is None
    assert env["stddev"] is None

    top = {tv["value"]: tv["count"] for tv in env["top_values"]}
    assert top["delivered"] == 5
    assert top["shipped"] == 2


def test_where_clause_on_real_sqlite(connector):
    env = _run(
        connector.analyze_column(
            table="orders",
            column="status",
            where_clause="amount >= 20",
        )
    )
    # amount >= 20 → rows 3, 5, 6, 7, 10 (5 rows; 10 has NULL status)
    assert env["row_count"] == 5
    assert env["null_count"] == 1


def test_pragma_table_info_used_for_columns(connector):
    """Verify _get_columns reads from PRAGMA, not information_schema
    (which SQLite doesn't have)."""
    cols = _run(connector._get_columns("orders", "main"))
    names = {c["column_name"] for c in cols}
    assert names == {"id", "status", "amount", "created_at"}


def test_invalid_column_rejected(connector):
    with pytest.raises(ValueError):
        _run(connector.analyze_column(
            table="orders", column="x; DROP TABLE y"
        ))
