"""Tests for PostgreSQLConnector.analyze_column — mixed in from
BaseSQLColumnStatsMixin (datalic-db-core).

Verifies:
  - The connector inherits analyze_column from the mixin
  - Our _execute_stats_query impl plumbs through to asyncpg correctly
  - Postgres uses the right dialect defaults (STDDEV, "col" quoting)
  - End-to-end envelope shape on numeric + categorical columns

No real DB — uses a stub pool/connection pattern already established in
test_writeback.py.
"""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from typing import Any

import pytest

from datalic_postgresql import PostgreSQLConnector


def _run(coro):
    return asyncio.new_event_loop().run_until_complete(coro)


class _StubConn:
    """asyncpg.Connection stub.  Records fetched queries, returns canned rows."""

    def __init__(self, responses: list[list[dict[str, Any]]]):
        self._responses = list(responses)
        self.queries: list[str] = []

    async def fetch(self, query: str, *params) -> list[dict[str, Any]]:
        self.queries.append(query)
        if not self._responses:
            return []
        rows = self._responses.pop(0)
        # asyncpg records are dict-like; our impl calls dict(r), so plain dicts are fine
        return rows

    async def execute(self, query: str, *args) -> str:
        self.queries.append(query)
        return ""


class _StubPool:
    def __init__(self, conn: _StubConn):
        self._conn = conn

    @asynccontextmanager
    async def acquire(self):
        yield self._conn


def _make_connector(responses: list[list[dict[str, Any]]]) -> PostgreSQLConnector:
    c = PostgreSQLConnector({"database": "test", "schema": "public"})
    c._pool = _StubPool(_StubConn(responses))
    return c


# ---------------------------------------------------------------------
# The connector actually has analyze_column from the mixin
# ---------------------------------------------------------------------


def test_analyze_column_inherited_from_mixin():
    from datalic_db_core.sql_column_stats import BaseSQLColumnStatsMixin

    assert issubclass(PostgreSQLConnector, BaseSQLColumnStatsMixin)
    assert hasattr(PostgreSQLConnector, "analyze_column")


# ---------------------------------------------------------------------
# Numeric column — envelope shape + Postgres dialect (STDDEV, "col")
# ---------------------------------------------------------------------


def test_analyze_column_numeric_returns_envelope():
    c = _make_connector([
        # _get_columns (information_schema)
        [{"column_name": "amount", "data_type": "numeric"}],
        # core aggregation
        [{
            "row_count": 1000,
            "non_null_count": 950,
            "distinct_count": 40,
            "min_val": 1.5,
            "max_val": 99.9,
            "avg_val": 42.3,
            "stddev_val": 15.7,
        }],
        # top-N
        [
            {"value": "42", "cnt": 30},
            {"value": "43", "cnt": 25},
        ],
    ])
    env = _run(c.analyze_column(table="orders", column="amount", top_n=10))

    assert env["row_count"] == 1000
    assert env["null_count"] == 50
    assert env["null_rate"] == pytest.approx(0.05)
    assert env["distinct_count"] == 40
    assert env["min"] == 1.5
    assert env["max"] == 99.9
    assert env["mean"] == 42.3
    assert env["stddev"] == 15.7
    assert env["inferred_type"] == "numeric"
    assert env["schema_type"] == "numeric"
    assert env["top_values"] == [
        {"value": "42", "count": 30},
        {"value": "43", "count": 25},
    ]

    # Dialect verification — core query uses STDDEV (Postgres spelling)
    # and double-quote identifiers
    core_q = c._pool._conn.queries[1]  # [0] is _get_columns, [1] is core agg
    assert "STDDEV(" in core_q
    assert '"amount"' in core_q
    assert '"public"."orders"' in core_q


# ---------------------------------------------------------------------
# Categorical column — no AVG/STDDEV issued; top-N returned
# ---------------------------------------------------------------------


def test_analyze_column_categorical_no_numeric_aggs():
    c = _make_connector([
        [{"column_name": "status", "data_type": "character varying"}],
        [{
            "row_count": 5000,
            "non_null_count": 5000,
            "distinct_count": 6,
            "min_val": "cancelled",
            "max_val": "shipped",
        }],
        [
            {"value": "delivered", "cnt": 2400},
            {"value": "shipped", "cnt": 900},
        ],
    ])
    env = _run(c.analyze_column(table="orders", column="status", top_n=10))

    assert env["inferred_type"] == "string"
    assert env["mean"] is None
    assert env["stddev"] is None
    assert env["top_values"][0] == {"value": "delivered", "count": 2400}

    # Core query for a non-numeric column must NOT include AVG / STDDEV
    core_q = c._pool._conn.queries[1]
    assert "AVG(" not in core_q
    assert "STDDEV(" not in core_q


# ---------------------------------------------------------------------
# where_clause reaches both queries
# ---------------------------------------------------------------------


def test_analyze_column_where_clause_applied():
    c = _make_connector([
        [{"column_name": "status", "data_type": "text"}],
        [{
            "row_count": 100,
            "non_null_count": 100,
            "distinct_count": 3,
            "min_val": "a",
            "max_val": "c",
        }],
        [{"value": "a", "cnt": 60}],
    ])
    _run(
        c.analyze_column(
            table="orders",
            column="status",
            where_clause="created_at >= '2026-01-01'",
        )
    )
    # queries[0] = _get_columns (no WHERE needed)
    # queries[1] = core aggregation with WHERE
    # queries[2] = top-N with WHERE
    assert "WHERE (created_at >= '2026-01-01')" in c._pool._conn.queries[1]
    assert "WHERE (created_at >= '2026-01-01')" in c._pool._conn.queries[2]


# ---------------------------------------------------------------------
# High-cardinality short-circuit
# ---------------------------------------------------------------------


def test_analyze_column_high_cardinality_skips_top_n():
    c = _make_connector([
        [{"column_name": "email", "data_type": "text"}],
        [{
            "row_count": 100_000,
            "non_null_count": 99_500,
            "distinct_count": 50_000,  # >> top_n*10 (100)
            "min_val": "a@a",
            "max_val": "z@z",
        }],
    ])
    env = _run(c.analyze_column(table="users", column="email", top_n=10))
    assert env["top_values"] is None
    assert "high cardinality" in env["top_values_skipped_reason"]
    # Only 2 queries ran (_get_columns + core); top-N was skipped
    assert len(c._pool._conn.queries) == 2


# ---------------------------------------------------------------------
# Pool lazy-connects if caller hasn't connected yet
# ---------------------------------------------------------------------


def test_analyze_column_connects_pool_if_needed(monkeypatch):
    c = PostgreSQLConnector({"database": "test"})
    # _pool is None initially
    assert c._pool is None

    connect_called = {"n": 0}

    async def fake_connect(self):
        connect_called["n"] += 1
        self._pool = _StubPool(_StubConn([
            [{"column_name": "x", "data_type": "integer"}],
            [{
                "row_count": 10,
                "non_null_count": 10,
                "distinct_count": 5,
                "min_val": 1, "max_val": 10,
                "avg_val": 5.5, "stddev_val": 3.0,
            }],
            [{"value": "5", "cnt": 2}],
        ]))

    monkeypatch.setattr(PostgreSQLConnector, "connect", fake_connect)
    _run(c.analyze_column(table="t", column="x"))
    assert connect_called["n"] == 1
