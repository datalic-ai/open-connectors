"""DuckDB SupportsObjectDDL — per-object DDL composition.

Fakes ``_execute_stats_query`` to return a queued result set per call (no live
DB). Asserts the catalog SQL DuckDB runs and the rendered CREATE text. The SQL
is asserted contract-style because DuckDB catalog-function column names are easy
to get wrong, and a refactor that drifts a column name should fail here.
"""

import asyncio

import pytest

from datalic_db_core import SupportsObjectDDL
from datalic_duckdb.connector import DuckDBConnector


class _FakeStats:
    """Records each SQL/params call and pops the next queued result set."""

    def __init__(self, result_sets):
        self._queue = list(result_sets)
        self.calls = []

    async def __call__(self, sql, params=None):
        self.calls.append((sql, params))
        return self._queue.pop(0) if self._queue else []


def _connector(result_sets=None):
    conn = DuckDBConnector.__new__(DuckDBConnector)
    conn._schema = "main"
    conn._execute_stats_query = _FakeStats(result_sets or [])
    return conn


def test_connector_satisfies_protocol():
    assert isinstance(_connector(), SupportsObjectDDL)


def test_non_ddl_category_raises_without_touching_db():
    conn = _connector()
    with pytest.raises(ValueError, match="no DDL for object category: indexes"):
        asyncio.run(conn.get_object_ddl("idx_t_id", "indexes"))
    assert conn._execute_stats_query.calls == []  # rejected before any query


def test_unknown_category_raises_without_touching_db():
    conn = _connector()
    with pytest.raises(ValueError, match="no DDL for object category: bogus"):
        asyncio.run(conn.get_object_ddl("x", "bogus"))
    assert conn._execute_stats_query.calls == []


def test_table_renders_catalog_sql():
    conn = _connector([[{"sql": "CREATE TABLE t(id INTEGER, \"name\" VARCHAR);"}]])
    ddl = asyncio.run(conn.get_object_ddl("t", "tables", namespace="user_data"))
    sql, params = conn._execute_stats_query.calls[0]
    assert "FROM duckdb_tables()" in sql
    assert "schema_name = ? AND table_name = ?" in sql
    assert params == ["user_data", "t"]
    assert ddl == 'CREATE TABLE t(id INTEGER, "name" VARCHAR);'


def test_view_renders_catalog_sql():
    conn = _connector([[{"sql": "CREATE VIEW v AS SELECT * FROM t;"}]])
    ddl = asyncio.run(conn.get_object_ddl("v", "views", namespace="sales"))
    sql, params = conn._execute_stats_query.calls[0]
    assert "FROM duckdb_views()" in sql
    assert "schema_name = ? AND view_name = ?" in sql
    assert params == ["sales", "v"]
    assert ddl == "CREATE VIEW v AS SELECT * FROM t;"


def test_sequence_composes_create_sequence():
    conn = _connector([[{
        "start_value": 5, "increment_by": 2, "min_value": 1,
        "max_value": 100, "cycle": False,
    }]])
    ddl = asyncio.run(conn.get_object_ddl("s", "sequences"))
    sql, params = conn._execute_stats_query.calls[0]
    assert "FROM duckdb_sequences()" in sql
    assert "schema_name = ? AND sequence_name = ?" in sql
    assert params == ["main", "s"]
    assert ddl.startswith('CREATE SEQUENCE "main"."s"')
    assert "START WITH 5" in ddl and "INCREMENT BY 2" in ddl
    assert "MINVALUE 1 MAXVALUE 100" in ddl
    assert "CYCLE" not in ddl  # cycle False


def test_sequence_emits_cycle_when_set():
    conn = _connector([[{
        "start_value": 1, "increment_by": 1, "min_value": 1,
        "max_value": 10, "cycle": True,
    }]])
    ddl = asyncio.run(conn.get_object_ddl("s", "sequences"))
    assert "CYCLE;" in ddl


def test_function_renders_macro_definition():
    conn = _connector([[{"macro_definition": "(x + 1)", "function_type": "macro"}]])
    ddl = asyncio.run(conn.get_object_ddl("add_one", "functions"))
    sql, params = conn._execute_stats_query.calls[0]
    assert "FROM duckdb_functions()" in sql
    assert "internal = false" in sql
    assert params == ["main", "add_one"]
    assert ddl == 'CREATE MACRO "main"."add_one" AS (x + 1);'


def test_function_without_macro_definition_raises():
    conn = _connector([[{"macro_definition": None, "function_type": "scalar"}]])
    with pytest.raises(ValueError, match="no DDL for function: main.weird"):
        asyncio.run(conn.get_object_ddl("weird", "functions"))


def test_missing_table_raises():
    conn = _connector([[]])
    with pytest.raises(ValueError, match="table not found: main.gone"):
        asyncio.run(conn.get_object_ddl("gone", "tables"))


def test_missing_view_raises():
    conn = _connector([[]])
    with pytest.raises(ValueError, match="view not found: main.gone"):
        asyncio.run(conn.get_object_ddl("gone", "views"))


def test_missing_sequence_raises():
    conn = _connector([[]])
    with pytest.raises(ValueError, match="sequence not found: main.gone"):
        asyncio.run(conn.get_object_ddl("gone", "sequences"))


def test_missing_function_raises():
    conn = _connector([[]])
    with pytest.raises(ValueError, match="function not found: main.gone"):
        asyncio.run(conn.get_object_ddl("gone", "functions"))
