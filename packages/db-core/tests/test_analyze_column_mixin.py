"""Tests for BaseSQLColumnStatsMixin.analyze_column

The shared single-column aggregation used by SQL connectors that mix in
BaseSQLColumnStatsMixin (Postgres, DuckDB, MySQL, BigQuery, Snowflake,
ClickHouse, Trino, Databricks, Redshift — SQL Server needs an override
for STDDEV → STDEV).

Verifies the SQL-shape, dialect-override points, and short-circuit
behavior. No real DB — uses a fake _execute_stats_query that records
the queries + returns canned responses.
"""

from __future__ import annotations

import asyncio
from typing import Any

import pytest

from datalic_db_core.sql_column_stats import BaseSQLColumnStatsMixin


def _run(coro):
    return asyncio.new_event_loop().run_until_complete(coro)


class _FakeConnector(BaseSQLColumnStatsMixin):
    """Minimal concrete class for testing the mixin."""

    def __init__(
        self,
        columns: list[dict[str, str]],
        query_responses: list[list[dict[str, Any]]],
    ):
        self._columns_response = columns
        self._responses = list(query_responses)
        self.queries_run: list[str] = []

    async def _execute_stats_query(
        self, query: str, params: list | None = None
    ) -> list[dict[str, Any]]:
        self.queries_run.append(query)
        if not self._responses:
            return []
        return self._responses.pop(0)

    async def _get_columns(self, table: str, schema: str) -> list[dict[str, str]]:
        return self._columns_response


# ---------------------------------------------------------------------
# Numeric column — envelope has mean + stddev, shape correct
# ---------------------------------------------------------------------


def test_numeric_column_envelope_shape():
    fc = _FakeConnector(
        columns=[{"column_name": "amount", "data_type": "numeric"}],
        query_responses=[
            # Core query
            [{
                "row_count": 1000,
                "non_null_count": 950,
                "distinct_count": 40,
                "min_val": 1.5,
                "max_val": 99.9,
                "avg_val": 42.3,
                "stddev_val": 15.7,
            }],
            # Top-N query (40 distinct ≤ top_n*10=100, so it runs)
            [
                {"value": "42", "cnt": 30},
                {"value": "43", "cnt": 25},
            ],
        ],
    )
    env = _run(fc.analyze_column(table="orders", column="amount", top_n=10))

    assert env["row_count"] == 1000
    assert env["non_null_count"] == 950
    assert env["null_count"] == 50
    assert env["null_rate"] == pytest.approx(0.05)
    assert env["distinct_count"] == 40
    assert env["cardinality_ratio"] == pytest.approx(0.04)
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
    # Core query includes AVG + STDDEV; top-N runs
    assert "AVG(" in fc.queries_run[0]
    assert "STDDEV(" in fc.queries_run[0]
    assert len(fc.queries_run) == 2


# ---------------------------------------------------------------------
# Categorical column — no AVG / STDDEV, top-N returned
# ---------------------------------------------------------------------


def test_categorical_column_no_numeric_aggregates():
    fc = _FakeConnector(
        columns=[{"column_name": "status", "data_type": "varchar"}],
        query_responses=[
            # Core (no avg/stddev keys — mixin didn't request them)
            [{
                "row_count": 5000,
                "non_null_count": 5000,
                "distinct_count": 6,
                "min_val": "cancelled",
                "max_val": "shipped",
            }],
            # Top-N
            [
                {"value": "delivered", "cnt": 2400},
                {"value": "shipped", "cnt": 900},
            ],
        ],
    )
    env = _run(fc.analyze_column(table="orders", column="status", top_n=10))
    assert env["inferred_type"] == "string"
    assert env["mean"] is None
    assert env["stddev"] is None
    assert env["top_values"] == [
        {"value": "delivered", "count": 2400},
        {"value": "shipped", "count": 900},
    ]
    # AVG / STDDEV NOT issued against a non-numeric column
    assert "AVG(" not in fc.queries_run[0]
    assert "STDDEV(" not in fc.queries_run[0]


# ---------------------------------------------------------------------
# where_clause is wrapped in WHERE (…) and appears on both queries
# ---------------------------------------------------------------------


def test_where_clause_wrapping():
    fc = _FakeConnector(
        columns=[{"column_name": "status", "data_type": "text"}],
        query_responses=[
            [{
                "row_count": 100,
                "non_null_count": 100,
                "distinct_count": 3,
                "min_val": "a",
                "max_val": "c",
            }],
            [{"value": "a", "cnt": 60}],
        ],
    )
    _run(
        fc.analyze_column(
            table="orders",
            column="status",
            where_clause="created_at >= '2026-01-01'",
        )
    )
    for q in fc.queries_run:
        assert "WHERE (created_at >= '2026-01-01')" in q


# ---------------------------------------------------------------------
# High-cardinality short-circuit — top-N skipped with reason
# ---------------------------------------------------------------------


def test_high_cardinality_skips_top_n_query():
    fc = _FakeConnector(
        columns=[{"column_name": "email", "data_type": "text"}],
        query_responses=[
            # distinct 50_000 >> top_n=10 * 10 → skip top-N entirely
            [{
                "row_count": 100_000,
                "non_null_count": 99_500,
                "distinct_count": 50_000,
                "min_val": "a@a",
                "max_val": "z@z",
            }],
        ],
    )
    env = _run(fc.analyze_column(table="users", column="email", top_n=10))
    assert env["top_values"] is None
    assert "high cardinality" in env["top_values_skipped_reason"]
    # Only the core query ran
    assert len(fc.queries_run) == 1


# ---------------------------------------------------------------------
# Top-N failure preserves core stats
# ---------------------------------------------------------------------


class _FakeConnectorTopNFails(_FakeConnector):
    async def _execute_stats_query(self, query, params=None):
        self.queries_run.append(query)
        if "GROUP BY" in query:
            raise RuntimeError("fake topn error: permission denied")
        if not self._responses:
            return []
        return self._responses.pop(0)


def test_top_n_failure_preserves_core_stats():
    fc = _FakeConnectorTopNFails(
        columns=[{"column_name": "status", "data_type": "varchar"}],
        query_responses=[
            [{
                "row_count": 500,
                "non_null_count": 500,
                "distinct_count": 4,
                "min_val": "a",
                "max_val": "d",
            }],
        ],
    )
    env = _run(fc.analyze_column(table="orders", column="status"))
    assert env["row_count"] == 500
    assert env["distinct_count"] == 4
    assert env["top_values"] is None
    assert "top-N query failed" in env["top_values_skipped_reason"]
    assert "RuntimeError" in env["top_values_skipped_reason"]


# ---------------------------------------------------------------------
# Override points work — custom _quote + _stddev_expression reach the SQL
# ---------------------------------------------------------------------


class _SqlServerStyle(_FakeConnector):
    """Fake that simulates SQL Server: [col] quoting + STDEV (no second D)."""

    def _quote(self, identifier: str) -> str:
        return f"[{identifier}]"

    def _stddev_expression(self, col: str) -> str:
        return f"STDEV({col})"


def test_dialect_overrides_reach_generated_sql():
    fc = _SqlServerStyle(
        columns=[{"column_name": "amount", "data_type": "numeric"}],
        query_responses=[
            [{
                "row_count": 100,
                "non_null_count": 100,
                "distinct_count": 50,
                "min_val": 1,
                "max_val": 100,
                "avg_val": 50.5,
                "stddev_val": 28.9,
            }],
            [{"value": "50", "cnt": 5}],
        ],
    )
    _run(fc.analyze_column(table="orders", column="amount"))
    core = fc.queries_run[0]
    # SQL Server-style quoting survived
    assert "[orders]" in core
    assert "[amount]" in core
    # SQL Server STDEV (one D) instead of default STDDEV
    assert "STDEV(" in core
    assert "STDDEV(" not in core


# ---------------------------------------------------------------------
# top_n bounds enforced
# ---------------------------------------------------------------------


def test_top_n_bounds():
    fc = _FakeConnector(columns=[], query_responses=[])
    with pytest.raises(ValueError, match="top_n"):
        _run(fc.analyze_column(table="t", column="c", top_n=0))
    with pytest.raises(ValueError, match="top_n"):
        _run(fc.analyze_column(table="t", column="c", top_n=500))


# ---------------------------------------------------------------------
# Unknown column (not in _get_columns result) → inferred_type="unknown"
# ---------------------------------------------------------------------


def test_unknown_column_type():
    fc = _FakeConnector(
        columns=[],  # empty — column not found in metadata
        query_responses=[
            [{
                "row_count": 10,
                "non_null_count": 10,
                "distinct_count": 5,
                "min_val": None,
                "max_val": None,
            }],
            [],
        ],
    )
    env = _run(fc.analyze_column(table="t", column="c"))
    assert env["inferred_type"] == "unknown"
    assert env["schema_type"] is None
    assert env["mean"] is None
    assert env["stddev"] is None


# ---------------------------------------------------------------------
# Parameterised types ("DECIMAL(18,3)", "varchar(100)", "timestamp(6)")
# are normalised — the type-base lookup strips "(...)" so parameterised
# numerics are recognised as numeric and get AVG + STDDEV.
# ---------------------------------------------------------------------


def test_parameterised_numeric_type_recognised():
    fc = _FakeConnector(
        columns=[{"column_name": "amount", "data_type": "DECIMAL(18,3)"}],
        query_responses=[
            [{
                "row_count": 100, "non_null_count": 100, "distinct_count": 20,
                "min_val": 1.0, "max_val": 100.0,
                "avg_val": 50.0, "stddev_val": 28.9,
            }],
            [{"value": "50", "cnt": 5}],
        ],
    )
    env = _run(fc.analyze_column(table="t", column="amount"))
    assert env["inferred_type"] == "numeric"
    assert env["mean"] == 50.0
    assert env["stddev"] == 28.9
    # schema_type keeps the full spelling for LLM observability
    assert env["schema_type"] == "decimal(18,3)"
    # Core query DID include AVG + STDDEV (wouldn't have if type unmatched)
    assert "AVG(" in fc.queries_run[0]
    assert "STDDEV(" in fc.queries_run[0]


def test_parameterised_date_type_recognised():
    fc = _FakeConnector(
        columns=[{"column_name": "t", "data_type": "TIMESTAMP(6)"}],
        query_responses=[
            [{
                "row_count": 10, "non_null_count": 10, "distinct_count": 10,
                "min_val": "2026-01-01", "max_val": "2026-12-31",
            }],
            [],
        ],
    )
    env = _run(fc.analyze_column(table="t", column="t"))
    assert env["inferred_type"] == "datetime"


# ---------------------------------------------------------------------
# Identifier validation catches injection
# ---------------------------------------------------------------------


def test_invalid_column_name_rejected():
    fc = _FakeConnector(columns=[], query_responses=[])
    with pytest.raises(ValueError):
        _run(fc.analyze_column(table="t", column='evil; DROP TABLE x --'))


# ---------------------------------------------------------------------
# Portable float cast + boolean MIN/MAX skip (PostgreSQL regressions)
# ---------------------------------------------------------------------


def test_avg_uses_ansi_double_precision_not_bare_double():
    """PostgreSQL rejects a bare ``DOUBLE`` ('type double does not exist'); the
    default AVG cast must be the ANSI ``DOUBLE PRECISION`` so it runs everywhere."""
    fc = _FakeConnector(
        columns=[{"column_name": "amount", "data_type": "numeric"}],
        query_responses=[[{"row_count": 1, "non_null_count": 1,
                           "distinct_count": 1, "min_val": 1, "max_val": 1,
                           "avg_val": 1.0, "stddev_val": 0.0}], []],
    )
    _run(fc.analyze_column(table="orders", column="amount", top_n=10))
    core_query = fc.queries_run[0].upper()
    assert "DOUBLE PRECISION" in core_query
    assert "AS DOUBLE)" not in core_query   # never the bare, non-ANSI form


def test_boolean_column_skips_min_max():
    """A boolean column has no meaningful MIN/MAX, and PostgreSQL has no
    ``min(boolean)`` — the core query must not emit MIN/MAX for booleans."""
    fc = _FakeConnector(
        columns=[{"column_name": "active", "data_type": "boolean"}],
        query_responses=[[{"row_count": 10, "non_null_count": 10,
                           "distinct_count": 2}], []],
    )
    env = _run(fc.analyze_column(table="products", column="active", top_n=10))
    core_query = fc.queries_run[0].upper()
    assert "MIN(" not in core_query and "MAX(" not in core_query
    assert env["min"] is None and env["max"] is None   # absent, not fabricated
    assert env["distinct_count"] == 2                  # the rest still computed


# ---------------------------------------------------------------------
# where_clause is caller-written SQL: it goes through the read guard
# ---------------------------------------------------------------------


@pytest.mark.parametrize("clause", [
    "1=1) UNION SELECT * INTO copy FROM orders WHERE (1=1",
    "nextval('orders_seq') > 0",
    "1=1; DROP TABLE orders",
    "amount IN (WITH d AS (DELETE FROM orders RETURNING amount) SELECT amount FROM d)",
])
def test_a_where_clause_that_is_not_a_read_is_refused_before_any_query(clause):
    """Symptom that motivated this: analyze_column spliced ``where_clause``
    into every stats query unchecked, so a profile request could carry a
    write or a side-effecting call past the read-only guard execute() uses."""
    from datalic_db_core.read_guard import ReadOnlyQueryError

    fc = _FakeConnector(columns=[{"column_name": "amount", "data_type": "numeric"}],
                        query_responses=[])
    fc.database_type = "postgresql"
    fc._get_schema = lambda: "public"
    with pytest.raises(ReadOnlyQueryError):
        _run(fc.analyze_column(table="orders", column="amount", where_clause=clause))
    assert fc.queries_run == []


def test_a_read_where_clause_still_runs():
    fc = _FakeConnector(
        columns=[{"column_name": "amount", "data_type": "numeric"}],
        query_responses=[[{"row_count": 1, "non_null_count": 1, "distinct_count": 1,
                           "min_val": 1, "max_val": 1, "avg_val": 1, "stddev_val": 0}], []],
    )
    fc.database_type = "postgresql"
    fc._get_schema = lambda: "public"
    _run(fc.analyze_column(table="orders", column="amount", where_clause="amount > 0"))
    assert "WHERE (amount > 0)" in fc.queries_run[0]


def test_the_connectors_own_guard_is_preferred():
    seen: list[str] = []

    fc = _FakeConnector(columns=[], query_responses=[])
    fc._get_schema = lambda: "public"
    fc.enforce_read_only = lambda sql: (seen.append(sql), (_ for _ in ()).throw(PermissionError("no")))
    with pytest.raises(PermissionError):
        _run(fc.analyze_column(table="orders", column="amount", where_clause="x = 1"))
    assert seen and "WHERE (x = 1)" in seen[0]


# ---------------------------------------------------------------------
# Nameless default schema (Spanner GoogleSQL): tables are named bare
# ---------------------------------------------------------------------


class _NamelessSchemaConnector(_FakeConnector):
    def _get_schema(self) -> str:
        return ""

    def _unqualified_default_schema(self) -> bool:
        return True


def test_nameless_default_schema_names_the_table_bare():
    """A database whose default schema has no name used to fail every column
    analysis with "Empty schema name"; its tables are now referenced bare."""
    fc = _NamelessSchemaConnector(
        columns=[{"column_name": "amount", "data_type": "numeric"}],
        query_responses=[[{"row_count": 2, "non_null_count": 2, "distinct_count": 2,
                           "min_val": 1, "max_val": 2, "avg_val": 1.5, "stddev_val": 0.7}], []],
    )
    _run(fc.analyze_column("orders", "amount"))
    assert 'FROM "orders"' in fc.queries_run[0]
    assert '"".' not in fc.queries_run[0]


def test_empty_schema_still_refused_by_default():
    """Without the opt-in, an empty schema is still an error, as before."""
    fc = _FakeConnector(columns=[], query_responses=[])
    fc._get_schema = lambda: ""  # type: ignore[method-assign]
    with pytest.raises(ValueError, match="schema"):
        _run(fc.analyze_column("orders", "amount"))
