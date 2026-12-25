"""Tests for DuckDBConnector.analyze_column — mixed in from
BaseSQLColumnStatsMixin (datalic-db-core).

Unlike Postgres/Mongo, DuckDB is an in-process engine — these tests run
against a real in-memory DuckDB, no stubbing required.
"""

from __future__ import annotations

import asyncio

import pytest

from datalic_duckdb import DuckDBConnector


def _run(coro):
    return asyncio.new_event_loop().run_until_complete(coro)


@pytest.fixture
def connector():
    c = DuckDBConnector({"path": ":memory:", "schema": "main"})
    _run(c.connect())
    # Seed a small dataset
    _run(c._execute_stats_query("""
        CREATE TABLE orders (
            id INTEGER,
            status VARCHAR,
            amount NUMERIC,
            created_at DATE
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
        (8, "delivered", None, "2026-01-08"),   # null amount
        (9, "delivered", 4.99, "2026-01-09"),
        (10, None, 59.99, "2026-01-10"),         # null status
    ]
    for r in rows:
        _run(c._execute_stats_query(
            f"INSERT INTO orders VALUES ({r[0]}, "
            f"{'NULL' if r[1] is None else repr(r[1])}, "
            f"{'NULL' if r[2] is None else r[2]}, "
            f"'{r[3]}')"
        ))
    yield c
    _run(c.disconnect())


# ---------------------------------------------------------------------
# Mixin is inherited
# ---------------------------------------------------------------------


def test_analyze_column_inherited():
    from datalic_db_core.sql_column_stats import BaseSQLColumnStatsMixin

    assert issubclass(DuckDBConnector, BaseSQLColumnStatsMixin)
    assert hasattr(DuckDBConnector, "analyze_column")


# ---------------------------------------------------------------------
# Numeric column — real DuckDB, real stats
# ---------------------------------------------------------------------


def test_analyze_column_numeric_on_real_duckdb(connector):
    env = _run(
        connector.analyze_column(table="orders", column="amount", top_n=5)
    )
    assert env["row_count"] == 10
    assert env["non_null_count"] == 9  # one NULL amount
    assert env["null_count"] == 1
    assert env["null_rate"] == pytest.approx(0.1)
    assert env["distinct_count"] == 9
    assert env["inferred_type"] == "numeric"
    assert env["min"] is not None
    assert env["max"] is not None
    # mean/stddev computed by DuckDB
    assert env["mean"] is not None
    assert env["stddev"] is not None
    # 9 distinct values, top_n=5, threshold = 50 → 9 < 50 → top-N returned
    assert env["top_values"] is not None
    assert len(env["top_values"]) <= 5


# ---------------------------------------------------------------------
# Categorical column — top-N reflects real frequencies
# ---------------------------------------------------------------------


def test_analyze_column_categorical_on_real_duckdb(connector):
    env = _run(
        connector.analyze_column(table="orders", column="status", top_n=10)
    )
    assert env["row_count"] == 10
    assert env["non_null_count"] == 9
    assert env["distinct_count"] == 4  # delivered, shipped, pending, cancelled
    assert env["inferred_type"] == "string"
    assert env["mean"] is None
    assert env["stddev"] is None

    # Fixture: 5 delivered (ids 1,2,3,8,9), 2 shipped (4,5), 1 pending
    # (6), 1 cancelled (7), 1 NULL (10).
    top_values = {tv["value"]: tv["count"] for tv in env["top_values"]}
    assert top_values["delivered"] == 5
    assert top_values["shipped"] == 2
    assert top_values["pending"] == 1
    assert top_values["cancelled"] == 1


# ---------------------------------------------------------------------
# where_clause filters the population end-to-end
# ---------------------------------------------------------------------


def test_analyze_column_where_clause_filters_real_data(connector):
    env = _run(
        connector.analyze_column(
            table="orders",
            column="status",
            where_clause="amount >= 20",
        )
    )
    # Rows with amount >= 20: id 3 (delivered), 5 (shipped), 6 (pending),
    #                        7 (cancelled), 10 (null status)
    # = 5 rows total, 4 non-null statuses
    assert env["row_count"] == 5
    assert env["non_null_count"] == 4
    assert env["null_count"] == 1


# ---------------------------------------------------------------------
# Date column — inferred_type is "datetime"
# ---------------------------------------------------------------------


def test_analyze_column_date_column(connector):
    env = _run(
        connector.analyze_column(table="orders", column="created_at", top_n=3)
    )
    assert env["inferred_type"] == "datetime"
    # DATE column: mean/stddev NOT computed (not numeric)
    assert env["mean"] is None
    assert env["stddev"] is None
    # min/max are populated
    assert env["min"] is not None
    assert env["max"] is not None


# ---------------------------------------------------------------------
# Invalid identifier rejected
# ---------------------------------------------------------------------


def test_invalid_column_rejected(connector):
    with pytest.raises(ValueError):
        _run(connector.analyze_column(table="orders", column="x; DROP TABLE y"))
