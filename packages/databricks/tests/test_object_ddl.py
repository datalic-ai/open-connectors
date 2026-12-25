"""Databricks SupportsObjectDDL — per-object DDL composition.

No live warehouse — the connector's async _execute_stats_query is faked to
record composed SQL and return canned rows, and get_ddl is stubbed, so we can
pin SHOW CREATE TABLE for views and the table delegation without a server.
"""

import asyncio

import pytest

from datalic_db_core import SupportsObjectDDL
from datalic_databricks.connector import DatabricksConnector


def _connector(rows=None):
    c = DatabricksConnector.__new__(DatabricksConnector)
    c.config = {}
    c._catalog = "main"
    c._schema = "sales"
    c._conn = object()
    c.calls = []

    async def _fake_exec(query, params=None):
        c.calls.append(query)
        return list(rows or [])

    c._execute_stats_query = _fake_exec  # type: ignore[method-assign]
    return c


def test_connector_satisfies_protocol():
    assert isinstance(_connector(), SupportsObjectDDL)


def test_non_ddl_category_raises_without_touching_db():
    c = _connector()
    with pytest.raises(ValueError, match="no DDL for object category: functions"):
        asyncio.run(c.get_object_ddl("calc_tax", "functions"))
    assert c.calls == []  # rejected before any query


def test_unknown_category_raises_without_touching_db():
    c = _connector()
    with pytest.raises(ValueError, match="no DDL for object category: bogus"):
        asyncio.run(c.get_object_ddl("x", "bogus"))
    assert c.calls == []


def test_table_delegates_to_get_ddl():
    c = _connector()

    async def _fake_get_ddl(name, schema=None):
        return f"CREATE TABLE {schema}.{name} (id INT);"

    c.get_ddl = _fake_get_ddl  # type: ignore[method-assign]
    ddl = asyncio.run(c.get_object_ddl("orders", "tables"))
    assert ddl == "CREATE TABLE sales.orders (id INT);"
    assert c.calls == []  # delegated, no object-DDL query


def test_table_delegates_with_explicit_namespace():
    c = _connector()
    seen = {}

    async def _fake_get_ddl(name, schema=None):
        seen["name"], seen["schema"] = name, schema
        return "CREATE TABLE ..."

    c.get_ddl = _fake_get_ddl  # type: ignore[method-assign]
    asyncio.run(c.get_object_ddl("orders", "tables", namespace="hr"))
    assert seen == {"name": "orders", "schema": "hr"}


def test_view_runs_show_create_table_qualified():
    c = _connector(rows=[{"createtab_stmt": "CREATE VIEW main.sales.v_rev AS SELECT 1"}])
    ddl = asyncio.run(c.get_object_ddl("v_rev", "views"))
    assert c.calls[0] == "SHOW CREATE TABLE main.sales.v_rev"
    assert ddl == "CREATE VIEW main.sales.v_rev AS SELECT 1"


def test_view_honours_explicit_namespace():
    c = _connector(rows=[{"createtab_stmt": "CREATE VIEW main.hr.v_x AS SELECT 1"}])
    asyncio.run(c.get_object_ddl("v_x", "views", namespace="hr"))
    assert c.calls[0] == "SHOW CREATE TABLE main.hr.v_x"


def test_view_joins_multiple_rows():
    c = _connector(rows=[{"createtab_stmt": "LINE 1"}, {"createtab_stmt": "LINE 2"}])
    ddl = asyncio.run(c.get_object_ddl("v_rev", "views"))
    assert ddl == "LINE 1\nLINE 2"


def test_missing_view_raises():
    c = _connector(rows=[])
    with pytest.raises(ValueError, match="view not found: main.sales.gone"):
        asyncio.run(c.get_object_ddl("gone", "views"))
