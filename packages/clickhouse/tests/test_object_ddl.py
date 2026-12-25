"""ClickHouse SupportsObjectDDL — per-object DDL via SHOW CREATE.

Fakes the connector's ``_execute_stats_query`` hook (the no-live-DB pattern
shared with test_object_list.py). Asserts which SHOW CREATE statement each
category issues, that non-DDL/unknown categories raise before any query, and
that a missing object raises rather than returning "".
"""

from __future__ import annotations

import asyncio

import pytest

from datalic_db_core import SupportsObjectDDL
from datalic_clickhouse import ClickHouseConnector


def _run(coro):
    return asyncio.run(coro)


class _RecordingConnector(ClickHouseConnector):
    """Records the DDL SQL and returns canned rows keyed by a needle match."""

    def __init__(self, db: str, responses: list[tuple[str, list[dict]]]):
        super().__init__({"database": db})
        self._responses = responses
        self.sql: list[str] = []

    async def _execute_stats_query(self, query, params=None):  # type: ignore[override]
        self.sql.append(query)
        for needle, rows in self._responses:
            if needle in query:
                return rows
        return []


def _conn(responses=None, db="analytics") -> _RecordingConnector:
    return _RecordingConnector(db, responses or [])


# ─── protocol compliance ─────────────────────────────────────────────────────

def test_connector_satisfies_protocol():
    assert isinstance(_conn(), SupportsObjectDDL)


# ─── non-DDL / unknown categories reject before any query ─────────────

def test_non_ddl_category_raises_without_touching_db():
    conn = _conn()
    with pytest.raises(ValueError, match="no DDL for object category: databases"):
        _run(conn.get_object_ddl("analytics", "databases"))
    assert conn.sql == []  # rejected before any query


def test_unknown_category_raises_without_touching_db():
    conn = _conn()
    with pytest.raises(ValueError, match="no DDL for object category: bogus"):
        _run(conn.get_object_ddl("x", "bogus"))
    assert conn.sql == []


# ─── tables: delegate to the connector's existing get_ddl ────────────────────

def test_table_delegates_to_get_ddl():
    conn = _conn()
    captured = {}

    async def _fake_get_ddl(name, schema=None):
        captured["name"] = name
        captured["schema"] = schema
        return f"CREATE TABLE {name} (id UInt64) ENGINE = MergeTree;"

    conn.get_ddl = _fake_get_ddl
    ddl = _run(conn.get_object_ddl("orders", "tables"))
    assert ddl == "CREATE TABLE orders (id UInt64) ENGINE = MergeTree;"
    assert captured == {"name": "orders", "schema": "analytics"}
    assert conn.sql == []  # delegated, no object-DDL query


def test_table_namespace_override_passed_to_get_ddl():
    conn = _conn()
    captured = {}

    async def _fake_get_ddl(name, schema=None):
        captured["schema"] = schema
        return "CREATE TABLE t (id UInt64) ENGINE = Memory;"

    conn.get_ddl = _fake_get_ddl
    _run(conn.get_object_ddl("t", "tables", namespace="staging"))
    assert captured["schema"] == "staging"


# ─── matviews / dictionaries / functions: SHOW CREATE per category ───────────

def test_matview_uses_show_create_table():
    conn = _conn([("SHOW CREATE TABLE", [
        {"statement": "CREATE MATERIALIZED VIEW analytics.daily TO analytics.sink AS SELECT 1"},
    ])])
    ddl = _run(conn.get_object_ddl("daily", "matviews"))
    assert conn.sql[0] == "SHOW CREATE TABLE `analytics`.`daily`"
    assert ddl.startswith("CREATE MATERIALIZED VIEW")


def test_matview_namespace_override_qualifies_name():
    conn = _conn([("SHOW CREATE TABLE", [{"statement": "CREATE MATERIALIZED VIEW x"}])])
    _run(conn.get_object_ddl("daily", "matviews", namespace="staging"))
    assert conn.sql[0] == "SHOW CREATE TABLE `staging`.`daily`"


def test_dictionary_uses_show_create_dictionary():
    conn = _conn([("SHOW CREATE DICTIONARY", [
        {"statement": "CREATE DICTIONARY analytics.geo_lookup (...)"},
    ])])
    ddl = _run(conn.get_object_ddl("geo_lookup", "dictionaries"))
    assert conn.sql[0] == "SHOW CREATE DICTIONARY `analytics`.`geo_lookup`"
    assert ddl.startswith("CREATE DICTIONARY")


def test_function_uses_bare_name_show_create_function():
    conn = _conn([("SHOW CREATE FUNCTION", [
        {"statement": "CREATE FUNCTION my_udf AS (x) -> x + 1"},
    ])])
    ddl = _run(conn.get_object_ddl("my_udf", "functions"))
    # Functions are server-global — no database qualifier.
    assert conn.sql[0] == "SHOW CREATE FUNCTION `my_udf`"
    assert ddl.startswith("CREATE FUNCTION")


def test_create_table_query_column_alias_is_read():
    # Some ClickHouse builds return the text under create_table_query.
    conn = _conn([("SHOW CREATE TABLE", [
        {"create_table_query": "CREATE MATERIALIZED VIEW analytics.mv AS SELECT 1"},
    ])])
    ddl = _run(conn.get_object_ddl("mv", "matviews"))
    assert ddl == "CREATE MATERIALIZED VIEW analytics.mv AS SELECT 1"


# ─── missing object raises rather than returning "" ───────────────────

def test_missing_dictionary_raises():
    conn = _conn([])  # no rows for any needle
    with pytest.raises(ValueError, match="dictionary not found: analytics.gone"):
        _run(conn.get_object_ddl("gone", "dictionaries"))


def test_missing_matview_raises():
    conn = _conn([])
    with pytest.raises(ValueError, match="materialized view not found: analytics.gone"):
        _run(conn.get_object_ddl("gone", "matviews"))


def test_empty_statement_row_raises():
    conn = _conn([("SHOW CREATE FUNCTION", [{"statement": ""}])])
    with pytest.raises(ValueError, match="function not found: analytics.empty"):
        _run(conn.get_object_ddl("empty", "functions"))
