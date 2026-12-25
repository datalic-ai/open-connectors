"""Snowflake object catalog: SupportsObjectList via SHOW commands.

No live warehouse — a fake cursor records each SHOW command and returns canned
name-keyed rows so we can pin the per-category SQL and DbObject shapes without a
server. Snowflake declares its OWN taxonomy (streams, tasks, stages, pipes,
secure views, warehouses, …) rather than the shared SQL base.
"""

import asyncio

import pytest

from datalic_db_core import DbObject, ObjectCategory
from datalic_db_core.objects import SupportsObjectList
from datalic_snowflake.connector import SnowflakeConnector


_EXPECTED_KEYS = [
    "databases",
    "schemas",
    "tables",
    "views",
    "matviews",
    "secure_views",
    "streams",
    "tasks",
    "stages",
    "file_formats",
    "pipes",
    "sequences",
    "functions",
    "procedures",
    "roles",
    "warehouses",
]


class _Cursor:
    def __init__(self, rows, columns):
        self._rows = rows
        self.description = [(c,) for c in columns] if columns else None
        self.calls = []

    def execute(self, sql, *params):
        self.calls.append(sql)

    def fetchall(self):
        return self._rows

    def fetchone(self):
        return self._rows[0] if self._rows else None

    def close(self):
        pass


class _Conn:
    def __init__(self, rows=None, columns=None):
        self._cursor = _Cursor(rows or [], columns or [])

    def cursor(self):
        return self._cursor


def _connector(rows=None, columns=None):
    c = SnowflakeConnector.__new__(SnowflakeConnector)
    c._read_only = False
    c._schema = "PUBLIC"
    c._conn = _Conn(rows, columns)
    return c


def test_connector_satisfies_object_list_protocol():
    c = _connector()
    assert isinstance(c, SupportsObjectList)


def test_categories_are_the_snowflake_taxonomy_in_order():
    c = _connector()
    cats = asyncio.run(c.list_object_categories())
    assert all(isinstance(x, ObjectCategory) for x in cats)
    assert [x.key for x in cats] == _EXPECTED_KEYS


def test_unknown_category_raises():
    c = _connector()
    with pytest.raises(ValueError, match="unknown object category"):
        asyncio.run(c.list_objects("bogus"))


def test_list_tables_issues_show_tables_scoped_to_schema():
    c = _connector(rows=[("ORDERS",), ("CUSTOMERS",)], columns=["name"])
    objs = asyncio.run(c.list_objects("tables"))
    sql = c._conn._cursor.calls[0]
    assert sql == 'SHOW TERSE TABLES IN SCHEMA "PUBLIC"'
    assert [o.name for o in objs] == ["ORDERS", "CUSTOMERS"]
    assert all(o.category == "tables" and o.namespace == "PUBLIC" for o in objs)
    assert objs[0].native_type == "TABLE"


def test_list_streams_issues_show_streams():
    c = _connector(rows=[("ORDER_STREAM",)], columns=["name"])
    objs = asyncio.run(c.list_objects("streams"))
    assert c._conn._cursor.calls[0] == 'SHOW STREAMS IN SCHEMA "PUBLIC"'
    assert objs == [
        DbObject("ORDER_STREAM", "streams", namespace="PUBLIC", native_type="STREAM")
    ]


def test_list_warehouses_issues_show_warehouses_account_level():
    c = _connector(rows=[("COMPUTE_WH",), ("LOAD_WH",)], columns=["name"])
    objs = asyncio.run(c.list_objects("warehouses"))
    assert c._conn._cursor.calls[0] == "SHOW WAREHOUSES"
    assert [o.name for o in objs] == ["COMPUTE_WH", "LOAD_WH"]
    assert all(o.category == "warehouses" and o.namespace is None for o in objs)
    assert objs[0].native_type == "WAREHOUSE"


def test_list_databases_issues_show_databases_account_level():
    c = _connector(rows=[("ANALYTICS",)], columns=["name"])
    objs = asyncio.run(c.list_objects("databases"))
    assert c._conn._cursor.calls[0] == "SHOW DATABASES"
    assert objs == [DbObject("ANALYTICS", "databases", native_type="DATABASE")]


def test_secure_views_filter_show_views_on_is_secure():
    c = _connector(
        rows=[("PUBLIC_V", "false"), ("SECRET_V", "true")],
        columns=["name", "is_secure"],
    )
    objs = asyncio.run(c.list_objects("secure_views"))
    assert c._conn._cursor.calls[0] == 'SHOW VIEWS IN SCHEMA "PUBLIC"'
    assert [o.name for o in objs] == ["SECRET_V"]
    assert objs[0].category == "secure_views"
    assert objs[0].native_type == "SECURE VIEW"


def test_list_objects_honors_explicit_namespace():
    c = _connector(rows=[("T",)], columns=["name"])
    asyncio.run(c.list_objects("tables", namespace="STAGING"))
    assert c._conn._cursor.calls[0] == 'SHOW TERSE TABLES IN SCHEMA "STAGING"'
