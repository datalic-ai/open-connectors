"""Tests for MySQLConnector.analyze_column — mixed in from
BaseSQLColumnStatsMixin with MySQL-specific overrides.
"""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from typing import Any


from datalic_mysql import MySQLConnector


def _run(coro):
    return asyncio.new_event_loop().run_until_complete(coro)


class _StubCursor:
    def __init__(self, responses: list[list[dict[str, Any]]]):
        self._responses = responses
        self._current: list[dict[str, Any]] = []
        self.queries: list[str] = []

    async def __aenter__(self):
        return self

    async def __aexit__(self, *a):
        return None

    async def execute(self, query: str, params=None):
        self.queries.append(query)
        self._current = self._responses.pop(0) if self._responses else []

    async def fetchall(self):
        return list(self._current)


class _StubConn:
    def __init__(self, cursor: _StubCursor):
        self._cursor = cursor

    def cursor(self, cursor_class=None):
        return self._cursor


class _StubPool:
    def __init__(self, conn: _StubConn):
        self._conn = conn

    @asynccontextmanager
    async def acquire(self):
        yield self._conn


def _make_connector(responses: list[list[dict[str, Any]]]) -> MySQLConnector:
    c = MySQLConnector({"database": "testdb"})
    cursor = _StubCursor(responses)
    c._pool = _StubPool(_StubConn(cursor))
    return c


def test_inherits_mixin():
    from datalic_db_core.sql_column_stats import BaseSQLColumnStatsMixin
    assert issubclass(MySQLConnector, BaseSQLColumnStatsMixin)


def test_mysql_dialect_overrides_reach_generated_sql():
    c = _make_connector([
        [{"column_name": "amount", "data_type": "decimal"}],
        [{
            "row_count": 100, "non_null_count": 100, "distinct_count": 20,
            "min_val": 1, "max_val": 100,
            "avg_val": 50.0, "stddev_val": 28.9,
        }],
        [{"value": "50", "cnt": 5}],
    ])
    _run(c.analyze_column(table="orders", column="amount"))
    # Fetch the last cursor so we can see the queries (shared instance)
    cursor = c._pool._conn._cursor
    core_q = cursor.queries[1]
    # MySQL-specific: backtick identifier quoting (not double-quote)
    assert "`orders`" in core_q
    assert "`amount`" in core_q
    # MySQL-specific: STDDEV_SAMP (not STDDEV — which in MySQL is
    # aliased to STDDEV_POP, population stddev, not what we want)
    assert "STDDEV_SAMP(" in core_q
    assert "STDDEV_POP(" not in core_q


def test_get_schema_uses_database():
    """MySQL uses the configured database as the 'schema' in
    information_schema queries — not 'public'."""
    c = _make_connector([
        [{"column_name": "x", "data_type": "int"}],
        [{
            "row_count": 10, "non_null_count": 10, "distinct_count": 5,
            "min_val": 1, "max_val": 10,
            "avg_val": 5.5, "stddev_val": 3.0,
        }],
        [{"value": "5", "cnt": 2}],
    ])
    _run(c.analyze_column(table="t", column="x"))
    # The _get_columns query embedded in the mixin references the schema;
    # for MySQL that should be "testdb" (self._database), not "public"
    cursor = c._pool._conn._cursor
    # _get_columns is the first query issued
    cols_q = cursor.queries[0]
    assert "table_schema = 'testdb'" in cols_q


def test_numeric_envelope_shape():
    c = _make_connector([
        [{"column_name": "amount", "data_type": "decimal(18,3)"}],
        [{
            "row_count": 1000, "non_null_count": 950, "distinct_count": 40,
            "min_val": 1.5, "max_val": 99.9,
            "avg_val": 42.3, "stddev_val": 15.7,
        }],
        [{"value": "42", "cnt": 30}],
    ])
    env = _run(c.analyze_column(table="orders", column="amount"))
    assert env["inferred_type"] == "numeric"
    assert env["mean"] == 42.3
    assert env["stddev"] == 15.7
    # Parameterised type stripped to base for matching
    assert env["schema_type"] == "decimal(18,3)"


def test_lazy_connect(monkeypatch):
    c = MySQLConnector({"database": "testdb"})
    assert c._pool is None
    connected = {"n": 0}

    async def fake_connect(self):
        connected["n"] += 1
        cursor = _StubCursor([
            [{"column_name": "x", "data_type": "int"}],
            [{
                "row_count": 5, "non_null_count": 5, "distinct_count": 3,
                "min_val": 1, "max_val": 3,
                "avg_val": 2.0, "stddev_val": 1.0,
            }],
            [{"value": "1", "cnt": 2}],
        ])
        self._pool = _StubPool(_StubConn(cursor))

    monkeypatch.setattr(MySQLConnector, "connect", fake_connect)
    _run(c.analyze_column(table="t", column="x"))
    assert connected["n"] == 1


def test_common_values_are_cast_with_a_type_mysql_has():
    """``CAST(x AS VARCHAR)`` is a syntax error in MySQL, so no column had its common values."""
    from datalic_mysql.connector import DorisConnector, MariaDBConnector, MySQLConnector, StarRocksConnector

    for cls in (MySQLConnector, MariaDBConnector):
        sql = cls._build_top_values_query(cls.__new__(cls), "`status`", "`shop`.`orders`")
        assert "CAST(`status` AS CHAR)" in sql
    for cls in (StarRocksConnector, DorisConnector):
        assert "AS VARCHAR)" in cls._build_top_values_query(cls.__new__(cls), "`s`", "`d`.`t`")
