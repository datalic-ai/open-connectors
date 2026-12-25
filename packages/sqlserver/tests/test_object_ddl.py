"""SQL Server SupportsObjectDDL — per-object DDL composition.

Fakes ``_execute_stats_query`` (records the SQL + bound params, returns canned
rows) so we can assert the dialect catalog SQL without a live server. Asserts
that programmable modules (views / procedures / functions / triggers) use
``OBJECT_DEFINITION(OBJECT_ID(?))`` verbatim, tables delegate to get_ddl,
sequences are composed, and unknown / missing objects raise.
"""

import asyncio

import pytest

from datalic_db_core import SupportsObjectDDL
from datalic_sqlserver.connector import SQLServerConnector


class _Recorder:
    """Stand-in for ``_execute_stats_query``: records (sql, params), returns rows."""

    def __init__(self, rows):
        self.rows = rows
        self.calls: list[tuple[str, list | None]] = []

    async def __call__(self, query, params=None):
        self.calls.append((query, params))
        return self.rows


def _connector(rows=None):
    conn = SQLServerConnector({"database": "test"})  # default schema = dbo
    conn._execute_stats_query = _Recorder(rows or [])  # type: ignore[method-assign]
    return conn


def test_connector_satisfies_protocol():
    assert isinstance(_connector(), SupportsObjectDDL)


def test_non_ddl_category_raises_without_touching_db():
    conn = _connector()
    with pytest.raises(ValueError, match="no DDL for object category: roles"):
        asyncio.run(conn.get_object_ddl("analyst", "roles"))
    assert conn._execute_stats_query.calls == []  # rejected before any query


def test_unknown_category_raises_without_touching_db():
    conn = _connector()
    with pytest.raises(ValueError, match="no DDL for object category: bogus"):
        asyncio.run(conn.get_object_ddl("x", "bogus"))
    assert conn._execute_stats_query.calls == []


def test_view_uses_object_definition_with_qualified_name():
    conn = _connector(rows=[{"definition": "CREATE VIEW v_active AS SELECT 1;"}])
    ddl = asyncio.run(conn.get_object_ddl("v_active", "views", namespace="sales"))
    sql, params = conn._execute_stats_query.calls[0]
    assert "OBJECT_DEFINITION(OBJECT_ID(?))" in sql
    assert params == ["sales.v_active"]
    assert ddl == "CREATE VIEW v_active AS SELECT 1;"


def test_procedure_uses_object_definition_default_schema():
    conn = _connector(rows=[{"definition": "CREATE PROCEDURE do_it AS SELECT 1;"}])
    ddl = asyncio.run(conn.get_object_ddl("do_it", "procedures"))
    sql, params = conn._execute_stats_query.calls[0]
    assert "OBJECT_DEFINITION(OBJECT_ID(?))" in sql
    assert params == ["dbo.do_it"]  # default schema applied
    assert ddl.startswith("CREATE PROCEDURE do_it")


def test_function_uses_object_definition():
    conn = _connector(rows=[{"definition": "CREATE FUNCTION fn_total() RETURNS int ..."}])
    ddl = asyncio.run(conn.get_object_ddl("fn_total", "functions", namespace="sales"))
    _, params = conn._execute_stats_query.calls[0]
    assert params == ["sales.fn_total"]
    assert "CREATE FUNCTION fn_total" in ddl


def test_trigger_uses_object_definition():
    conn = _connector(rows=[{"definition": "CREATE TRIGGER trg AFTER INSERT ..."}])
    ddl = asyncio.run(conn.get_object_ddl("trg", "triggers"))
    sql, params = conn._execute_stats_query.calls[0]
    assert "OBJECT_DEFINITION(OBJECT_ID(?))" in sql and params == ["dbo.trg"]
    assert ddl.startswith("CREATE TRIGGER trg")


def test_missing_module_definition_raises():
    # OBJECT_ID unknown → OBJECT_DEFINITION NULL → raise rather than empty CREATE.
    conn = _connector(rows=[{"definition": None}])
    with pytest.raises(ValueError, match="view not found: dbo.gone"):
        asyncio.run(conn.get_object_ddl("gone", "views"))


def test_missing_module_no_rows_raises():
    conn = _connector(rows=[])
    with pytest.raises(ValueError, match="procedure not found: dbo.gone"):
        asyncio.run(conn.get_object_ddl("gone", "procedures"))


def test_sequence_composes_create_sequence():
    conn = _connector(rows=[{
        "data_type": "bigint", "start_value": 1, "increment": 1,
        "minimum_value": 1, "maximum_value": 9223372036854775807,
        "is_cycling": False,
    }])
    ddl = asyncio.run(conn.get_object_ddl("order_seq", "sequences", namespace="sales"))
    sql, _ = conn._execute_stats_query.calls[0]
    assert "sys.sequences" in sql and "s.name = 'sales'" in sql
    assert ddl.startswith("CREATE SEQUENCE [sales].[order_seq]")
    assert "AS bigint" in ddl and "INCREMENT BY 1" in ddl
    assert "NO CYCLE" in ddl and "\n    CYCLE" not in ddl


def test_sequence_cycle_flag_renders_cycle():
    conn = _connector(rows=[{
        "data_type": "int", "start_value": 0, "increment": 1,
        "minimum_value": 0, "maximum_value": 100, "is_cycling": True,
    }])
    ddl = asyncio.run(conn.get_object_ddl("ring", "sequences"))
    assert ddl.rstrip(";").endswith("CYCLE") and "NO CYCLE" not in ddl


def test_missing_sequence_raises():
    conn = _connector(rows=[])
    with pytest.raises(ValueError, match="sequence not found: dbo.gone"):
        asyncio.run(conn.get_object_ddl("gone", "sequences"))


def test_table_delegates_to_get_ddl():
    conn = _connector()

    async def _fake_get_ddl(name, schema=None):
        return f"CREATE TABLE [{schema}].[{name}] ([id] int);"

    conn.get_ddl = _fake_get_ddl
    ddl = asyncio.run(conn.get_object_ddl("orders", "tables", namespace="sales"))
    assert ddl == "CREATE TABLE [sales].[orders] ([id] int);"
    assert conn._execute_stats_query.calls == []  # delegated, no object-DDL query
