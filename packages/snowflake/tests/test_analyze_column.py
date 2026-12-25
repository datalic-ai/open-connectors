"""Tests for SnowflakeConnector.analyze_column — mixed in from
BaseSQLColumnStatsMixin with minor Snowflake-specific override.
"""

from __future__ import annotations

import asyncio
from typing import Any


from datalic_snowflake import SnowflakeConnector


def _run(coro):
    return asyncio.new_event_loop().run_until_complete(coro)


class _StubCursor:
    def __init__(self, responses: list[list[dict[str, Any]]]):
        self._responses = responses
        self._current: list[dict[str, Any]] = []
        self.description = None
        self.queries: list[str] = []

    def execute(self, query: str, params=None):
        self.queries.append(query)
        self._current = self._responses.pop(0) if self._responses else []
        if self._current:
            # Snowflake mimics uppercase column names by default
            self.description = [
                (k.upper(),) for k in self._current[0].keys()
            ]
        else:
            self.description = []

    def fetchall(self):
        # Return tuple rows to mimic the real driver
        return [
            tuple(row[k] for k in row)
            for row in self._current
        ]

    def close(self):
        pass


class _StubConn:
    def __init__(self, cursor: _StubCursor):
        self._cursor = cursor

    def cursor(self):
        return self._cursor

    def close(self):
        pass


def _make_connector(responses: list[list[dict[str, Any]]]) -> SnowflakeConnector:
    c = SnowflakeConnector({"account": "x", "database": "d", "schema": "PUBLIC"})
    c._conn = _StubConn(_StubCursor(responses))
    return c


def test_inherits_mixin():
    from datalic_db_core.sql_column_stats import BaseSQLColumnStatsMixin
    assert issubclass(SnowflakeConnector, BaseSQLColumnStatsMixin)


def test_snowflake_uppercase_column_names_normalised_to_lowercase():
    """Snowflake's driver uppercases column names in description; the
    connector's _execute_stats_query lowercases them to match the mixin's
    expected alias names (row_count, non_null_count, etc.)."""
    c = _make_connector([
        [{"column_name": "amount", "data_type": "NUMBER"}],
        [{
            "row_count": 100, "non_null_count": 100, "distinct_count": 20,
            "min_val": 1, "max_val": 100,
            "avg_val": 50.0, "stddev_val": 28.9,
        }],
        [{"value": "50", "cnt": 5}],
    ])
    env = _run(c.analyze_column(table="orders", column="amount"))
    assert env["row_count"] == 100
    assert env["mean"] == 50.0


def test_snowflake_dialect_defaults_apply():
    c = _make_connector([
        [{"column_name": "amount", "data_type": "NUMBER(18,3)"}],
        [{
            "row_count": 10, "non_null_count": 10, "distinct_count": 5,
            "min_val": 1, "max_val": 10,
            "avg_val": 5.5, "stddev_val": 3.0,
        }],
        [{"value": "5", "cnt": 2}],
    ])
    _run(c.analyze_column(table="orders", column="amount"))
    core_q = c._conn._cursor.queries[1]
    # Default double-quote identifier quoting
    assert '"amount"' in core_q
    # Default STDDEV (alias for STDDEV_SAMP in Snowflake)
    assert "STDDEV(" in core_q
    # Bare AVG — no DOUBLE cast
    assert "AVG(\"amount\")" in core_q
    assert "CAST(" not in core_q


def test_string_column_excludes_numeric_aggs():
    c = _make_connector([
        [{"column_name": "status", "data_type": "VARCHAR"}],
        [{
            "row_count": 10, "non_null_count": 10, "distinct_count": 3,
            "min_val": "a", "max_val": "c",
        }],
        [{"value": "a", "cnt": 5}],
    ])
    _run(c.analyze_column(table="t", column="status"))
    core_q = c._conn._cursor.queries[1]
    assert "AVG(" not in core_q
    assert "STDDEV(" not in core_q
