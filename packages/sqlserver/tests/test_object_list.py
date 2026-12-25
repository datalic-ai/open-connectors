"""SQL Server SupportsObjectList — category contract + per-category SQL.

Fakes ``_execute_stats_query`` (records the SQL, returns canned rows) so we can
assert the dialect catalog SQL and row mapping without a live server. The
category set is the contract the Console tree renders, so it's pinned
explicitly.
"""

import asyncio

import pytest

from datalic_db_core import SupportsObjectList
from datalic_sqlserver.connector import SQLServerConnector


class _Recorder:
    """Stand-in for the connector's ``_execute_stats_query``.

    Records each SQL string it's handed and returns ``rows`` verbatim.
    """

    def __init__(self, rows):
        self.rows = rows
        self.calls: list[str] = []

    async def __call__(self, query, params=None):
        self.calls.append(query)
        return self.rows


def _connector(rows=None):
    conn = SQLServerConnector({"database": "test"})  # default schema = dbo
    conn._execute_stats_query = _Recorder(rows or [])  # type: ignore[method-assign]
    return conn


def test_connector_satisfies_protocol():
    assert isinstance(_connector(), SupportsObjectList)


def test_category_set_is_sqlserver_taxonomy():
    cats = asyncio.run(_connector().list_object_categories())
    keys = [c.key for c in cats]
    assert keys == [
        "schemas", "tables", "views", "procedures", "functions",
        "triggers", "sequences", "indexes", "synonyms", "types", "roles",
    ]
    # Categories carry UI hints the tree renders verbatim.
    tables = next(c for c in cats if c.key == "tables")
    assert tables.label == "Tables" and tables.has_ddl and tables.has_children
    assert tables.native_term == "BASE TABLE"
    # Only schemas/tables/views are expandable.
    expandable = {c.key for c in cats if c.has_children}
    assert expandable == {"schemas", "tables", "views"}


def test_unknown_category_raises():
    with pytest.raises(ValueError, match="unknown object category: bogus"):
        asyncio.run(_connector().list_objects("bogus"))


def test_tables_query_uses_sys_tables_and_schema():
    conn = _connector(rows=[{"name": "orders"}, {"name": "customers"}])
    objs = asyncio.run(conn.list_objects("tables", namespace="sales"))
    sql = conn._execute_stats_query.calls[0]
    assert "sys.tables" in sql
    assert "s.name = 'sales'" in sql
    assert [o.name for o in objs] == ["orders", "customers"]
    assert objs[0].category == "tables" and objs[0].namespace == "sales"
    assert objs[0].native_type == "BASE TABLE"


def test_tables_default_schema_applied():
    conn = _connector(rows=[{"name": "t1"}])
    asyncio.run(conn.list_objects("tables"))
    assert "s.name = 'dbo'" in conn._execute_stats_query.calls[0]


def test_sequences_query_uses_sys_sequences():
    conn = _connector(rows=[{"name": "order_seq"}])
    objs = asyncio.run(conn.list_objects("sequences", namespace="sales"))
    sql = conn._execute_stats_query.calls[0]
    assert "sys.sequences" in sql and "s.name = 'sales'" in sql
    assert objs[0].name == "order_seq" and objs[0].native_type == "SEQUENCE"


def test_synonyms_query_uses_sys_synonyms():
    conn = _connector(rows=[{"name": "syn_orders"}])
    objs = asyncio.run(conn.list_objects("synonyms"))
    sql = conn._execute_stats_query.calls[0]
    assert "sys.synonyms" in sql
    assert objs[0].name == "syn_orders" and objs[0].native_type == "SYNONYM"


def test_types_query_filters_user_defined():
    conn = _connector(rows=[{"name": "ssn"}])
    objs = asyncio.run(conn.list_objects("types"))
    sql = conn._execute_stats_query.calls[0]
    assert "sys.types" in sql and "is_user_defined = 1" in sql
    assert objs[0].name == "ssn" and objs[0].native_type == "TYPE"


def test_indexes_carry_parent_table_in_meta():
    conn = _connector(rows=[{"name": "ix_orders_date", "tbl": "orders"}])
    objs = asyncio.run(conn.list_objects("indexes", namespace="sales"))
    sql = conn._execute_stats_query.calls[0]
    assert "sys.indexes" in sql and "i.name IS NOT NULL" in sql
    assert objs[0].meta["table"] == "orders"


def test_triggers_are_database_wide_with_parent_meta():
    conn = _connector(rows=[{"name": "trg_audit", "parent": "orders"}])
    objs = asyncio.run(conn.list_objects("triggers", namespace="ignored"))
    sql = conn._execute_stats_query.calls[0]
    assert "sys.triggers" in sql and "is_ms_shipped = 0" in sql
    assert objs[0].meta["table"] == "orders" and objs[0].namespace is None


def test_roles_map_principal_type_to_native_type():
    conn = _connector(rows=[
        {"name": "analyst", "type": "R"},
        {"name": "app_login", "type": "S"},
    ])
    objs = asyncio.run(conn.list_objects("roles"))
    sql = conn._execute_stats_query.calls[0]
    assert "sys.database_principals" in sql and "is_fixed_role = 0" in sql
    assert objs[0].native_type == "ROLE"
    assert objs[1].native_type == "SQL_USER"


def test_schemas_exclude_system_and_db_fixed():
    conn = _connector(rows=[{"name": "sales"}])
    objs = asyncio.run(conn.list_objects("schemas"))
    sql = conn._execute_stats_query.calls[0]
    assert "sys.schemas" in sql and "'sys'" in sql and "db[_]%" in sql
    assert objs[0].name == "sales" and objs[0].native_type == "SCHEMA"


def test_functions_query_covers_function_object_types():
    conn = _connector(rows=[{"name": "fn_total"}])
    objs = asyncio.run(conn.list_objects("functions", namespace="sales"))
    sql = conn._execute_stats_query.calls[0]
    assert "sys.objects" in sql and "'FN'" in sql and "s.name = 'sales'" in sql
    assert objs[0].native_type == "FUNCTION"
