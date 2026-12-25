"""Tests for BigQueryConnector.analyze_column — mixed in from
BaseSQLColumnStatsMixin with BigQuery-specific overrides.
"""

from __future__ import annotations

import asyncio
from typing import Any


from datalic_bigquery import BigQueryConnector


def _run(coro):
    return asyncio.new_event_loop().run_until_complete(coro)


class _StubClient:
    """Stand-in for google.cloud.bigquery.Client."""

    def __init__(self, responses: list[list[dict[str, Any]]]):
        self._responses = responses
        self.queries: list[str] = []

    def query(self, query: str):
        self.queries.append(query)
        response = self._responses.pop(0) if self._responses else []
        return _StubJob(response)

    def close(self):
        pass


class _StubJob:
    def __init__(self, rows):
        self._rows = rows

    def result(self):
        # BQ Row objects are dict-convertible; our impl does dict(row)
        return iter(self._rows)


def _make_connector(responses: list[list[dict[str, Any]]]) -> BigQueryConnector:
    c = BigQueryConnector({"project": "myproj", "dataset": "myds"})
    c._client = _StubClient(responses)
    return c


def test_inherits_mixin():
    from datalic_db_core.sql_column_stats import BaseSQLColumnStatsMixin
    assert issubclass(BigQueryConnector, BaseSQLColumnStatsMixin)


def test_bigquery_dialect_overrides_reach_generated_sql():
    c = _make_connector([
        # _get_columns (BQ INFORMATION_SCHEMA.COLUMNS — per-dataset path)
        [{"column_name": "amount", "data_type": "NUMERIC"}],
        # core
        [{
            "row_count": 100, "non_null_count": 100, "distinct_count": 20,
            "min_val": 1, "max_val": 100,
            "avg_val": 50.0, "stddev_val": 28.9,
        }],
        # top-N
        [{"value": "50", "cnt": 5}],
    ])
    _run(c.analyze_column(table="orders", column="amount"))

    # _get_columns query uses BQ's INFORMATION_SCHEMA.COLUMNS, fully-qualified
    cols_q = c._client.queries[0]
    assert "myproj.myds.INFORMATION_SCHEMA.COLUMNS" in cols_q
    assert "table_name = 'orders'" in cols_q

    # Core query: backticks (not double-quote) on identifiers
    core_q = c._client.queries[1]
    assert "`orders`" in core_q
    assert "`amount`" in core_q
    # STDDEV is the alias for STDDEV_SAMP in BigQuery — mixin default OK
    assert "STDDEV(" in core_q
    # BigQuery AVG — no DOUBLE cast (DOUBLE isn't a BQ type; FLOAT64 is)
    assert "AVG(`amount`)" in core_q
    assert "CAST(" not in core_q


def test_numeric_envelope_shape():
    c = _make_connector([
        [{"column_name": "revenue", "data_type": "FLOAT64"}],
        [{
            "row_count": 500, "non_null_count": 495, "distinct_count": 100,
            "min_val": 0.01, "max_val": 9999.99,
            "avg_val": 123.45, "stddev_val": 67.89,
        }],
        [{"value": "123", "cnt": 10}],
    ])
    env = _run(c.analyze_column(table="t", column="revenue"))
    assert env["inferred_type"] == "numeric"
    assert env["row_count"] == 500
    assert env["null_count"] == 5
    assert env["mean"] == 123.45
    assert env["stddev"] == 67.89


def test_string_column_no_numeric_aggregates():
    c = _make_connector([
        [{"column_name": "status", "data_type": "STRING"}],
        [{
            "row_count": 10, "non_null_count": 10, "distinct_count": 3,
            "min_val": "a", "max_val": "c",
        }],
        [{"value": "a", "cnt": 5}],
    ])
    _run(c.analyze_column(table="t", column="status"))
    core_q = c._client.queries[1]
    assert "AVG(" not in core_q
    assert "STDDEV(" not in core_q


def test_high_cardinality_short_circuits():
    c = _make_connector([
        [{"column_name": "email", "data_type": "STRING"}],
        [{
            "row_count": 100_000, "non_null_count": 99_500,
            "distinct_count": 50_000,
            "min_val": "a@a", "max_val": "z@z",
        }],
    ])
    env = _run(c.analyze_column(table="u", column="email", top_n=10))
    assert env["top_values"] is None
    assert "high cardinality" in env["top_values_skipped_reason"]
    assert len(c._client.queries) == 2  # _get_columns + core only
