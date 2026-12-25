"""Tests for MySQLConnector's SupportsObjectDDL — mixed in from
MySQLObjectDDLMixin.

Pins the DDL-capable category set (tables/views/procedures/functions/triggers,
matching the has_ddl=True ObjectCategory entries), the non-DDL guard
firing before any query, table delegation to the existing get_ddl, the right
SHOW CREATE verb per category, and the missing-object guard. A fake
_execute_stats_query records the composed SQL and returns canned dict rows, so
no live MySQL is needed.
"""

from __future__ import annotations

import asyncio

import pytest

from datalic_db_core import SupportsObjectDDL
from datalic_mysql import MySQLConnector


def _run(coro):
    return asyncio.new_event_loop().run_until_complete(coro)


def _conn(rows: list[dict] | None = None) -> MySQLConnector:
    """A MySQLConnector whose _execute_stats_query is faked: it records each
    composed query and returns the canned rows (one set for the single SHOW
    CREATE the DDL path issues)."""
    c = MySQLConnector({"database": "shop"})
    c.calls = []

    async def _fake(query: str, params=None):
        c.calls.append(query)
        return rows or []

    c._execute_stats_query = _fake  # type: ignore[method-assign]
    return c


def test_satisfies_protocol():
    assert isinstance(_conn(), SupportsObjectDDL)


def test_non_ddl_category_raises_without_touching_db():
    c = _conn()
    with pytest.raises(ValueError, match="no DDL for object category: indexes"):
        _run(c.get_object_ddl("idx_x", "indexes"))
    assert c.calls == []  # rejected before any query


def test_unknown_category_raises_without_touching_db():
    c = _conn()
    with pytest.raises(ValueError, match="no DDL for object category: bogus"):
        _run(c.get_object_ddl("x", "bogus"))
    assert c.calls == []


def test_table_delegates_to_get_ddl():
    c = _conn()

    async def _fake_get_ddl(name, schema=None):
        return f"CREATE TABLE `{name}` (id int);"

    c.get_ddl = _fake_get_ddl  # type: ignore[method-assign]
    ddl = _run(c.get_object_ddl("orders", "tables"))
    assert ddl == "CREATE TABLE `orders` (id int);"
    assert c.calls == []  # delegated, no object-DDL query


def test_view_issues_show_create_view_and_reads_create_column():
    c = _conn([{"View": "v_sales", "Create View": "CREATE VIEW `v_sales` AS SELECT 1"}])
    ddl = _run(c.get_object_ddl("v_sales", "views", namespace="shop"))
    assert c.calls[0] == "SHOW CREATE VIEW `shop`.`v_sales`"
    assert ddl == "CREATE VIEW `v_sales` AS SELECT 1"


def test_procedure_issues_show_create_procedure():
    c = _conn([{
        "Procedure": "sp_reorder", "sql_mode": "",
        "Create Procedure": "CREATE PROCEDURE `sp_reorder`() BEGIN END",
    }])
    ddl = _run(c.get_object_ddl("sp_reorder", "procedures"))
    assert c.calls[0] == "SHOW CREATE PROCEDURE `shop`.`sp_reorder`"
    assert ddl == "CREATE PROCEDURE `sp_reorder`() BEGIN END"


def test_function_issues_show_create_function():
    c = _conn([{
        "Function": "fn_total", "sql_mode": "",
        "Create Function": "CREATE FUNCTION `fn_total`() RETURNS int RETURN 1",
    }])
    ddl = _run(c.get_object_ddl("fn_total", "functions"))
    assert c.calls[0] == "SHOW CREATE FUNCTION `shop`.`fn_total`"
    assert ddl == "CREATE FUNCTION `fn_total`() RETURNS int RETURN 1"


def test_trigger_reads_sql_original_statement_column():
    # SHOW CREATE TRIGGER puts the body in "SQL Original Statement", not a
    # "Create *" column — the robust reader must still find it.
    c = _conn([{
        "Trigger": "trg_audit", "sql_mode": "",
        "SQL Original Statement": "CREATE TRIGGER `trg_audit` AFTER INSERT ON `orders` FOR EACH ROW BEGIN END",
    }])
    ddl = _run(c.get_object_ddl("trg_audit", "triggers"))
    assert c.calls[0] == "SHOW CREATE TRIGGER `shop`.`trg_audit`"
    assert ddl.startswith("CREATE TRIGGER `trg_audit`")


def test_missing_object_raises():
    c = _conn(rows=[])
    with pytest.raises(ValueError, match="view not found: shop.gone"):
        _run(c.get_object_ddl("gone", "views"))
