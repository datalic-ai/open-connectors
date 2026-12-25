"""Snowflake SupportsObjectDDL — per-object DDL via GET_DDL.

No live warehouse — a fake cursor records each query and returns a canned
single-row result so we can pin the exact GET_DDL call (type + qualified name)
without a server. Mirrors the no-live-DB pattern in test_object_list.py.
"""

import asyncio

import pytest

from datalic_db_core import SupportsObjectDDL
from datalic_snowflake.connector import SnowflakeConnector


class _Cursor:
    def __init__(self, rows):
        self._rows = rows
        self.description = None
        self.calls = []

    def execute(self, sql, *params):
        self.calls.append((sql, params))

    def fetchall(self):
        return self._rows

    def close(self):
        pass


class _Conn:
    def __init__(self, rows):
        self._cursor = _Cursor(rows)

    def cursor(self):
        return self._cursor


def _connector(rows=None):
    c = SnowflakeConnector.__new__(SnowflakeConnector)
    c._read_only = False
    c._schema = "PUBLIC"
    c._conn = _Conn(rows if rows is not None else [])
    return c


def test_connector_satisfies_object_ddl_protocol():
    assert isinstance(_connector(), SupportsObjectDDL)


def test_non_ddl_category_raises_without_touching_db():
    c = _connector()
    with pytest.raises(ValueError, match="no DDL for object category: warehouses"):
        asyncio.run(c.get_object_ddl("COMPUTE_WH", "warehouses"))
    assert c._conn._cursor.calls == []  # rejected before any query


def test_unknown_category_raises_without_touching_db():
    c = _connector()
    with pytest.raises(ValueError, match="no DDL for object category: bogus"):
        asyncio.run(c.get_object_ddl("x", "bogus"))
    assert c._conn._cursor.calls == []


def test_view_issues_get_ddl_view():
    c = _connector(rows=[("CREATE VIEW V_ACTIVE AS SELECT 1;",)])
    ddl = asyncio.run(c.get_object_ddl("V_ACTIVE", "views", namespace="SALES"))
    sql, _ = c._conn._cursor.calls[0]
    assert sql == "SELECT GET_DDL('VIEW', 'SALES.V_ACTIVE')"
    assert ddl == "CREATE VIEW V_ACTIVE AS SELECT 1;"


def test_matview_uses_get_ddl_view_type():
    c = _connector(rows=[("CREATE MATERIALIZED VIEW MV AS SELECT 1;",)])
    asyncio.run(c.get_object_ddl("MV", "matviews"))
    sql, _ = c._conn._cursor.calls[0]
    assert sql == "SELECT GET_DDL('VIEW', 'PUBLIC.MV')"


def test_secure_view_uses_get_ddl_view_type():
    c = _connector(rows=[("CREATE SECURE VIEW SV AS SELECT 1;",)])
    asyncio.run(c.get_object_ddl("SV", "secure_views"))
    sql, _ = c._conn._cursor.calls[0]
    assert sql == "SELECT GET_DDL('VIEW', 'PUBLIC.SV')"


def test_stream_issues_get_ddl_stream():
    c = _connector(rows=[("CREATE STREAM S ...;",)])
    asyncio.run(c.get_object_ddl("S", "streams"))
    sql, _ = c._conn._cursor.calls[0]
    assert sql == "SELECT GET_DDL('STREAM', 'PUBLIC.S')"


def test_task_issues_get_ddl_task():
    c = _connector(rows=[("CREATE TASK T ...;",)])
    asyncio.run(c.get_object_ddl("T", "tasks"))
    sql, _ = c._conn._cursor.calls[0]
    assert sql == "SELECT GET_DDL('TASK', 'PUBLIC.T')"


def test_file_format_issues_get_ddl_file_format():
    c = _connector(rows=[("CREATE FILE FORMAT FF ...;",)])
    asyncio.run(c.get_object_ddl("FF", "file_formats"))
    sql, _ = c._conn._cursor.calls[0]
    assert sql == "SELECT GET_DDL('FILE_FORMAT', 'PUBLIC.FF')"


def test_pipe_issues_get_ddl_pipe():
    c = _connector(rows=[("CREATE PIPE P ...;",)])
    asyncio.run(c.get_object_ddl("P", "pipes"))
    sql, _ = c._conn._cursor.calls[0]
    assert sql == "SELECT GET_DDL('PIPE', 'PUBLIC.P')"


def test_sequence_issues_get_ddl_sequence():
    c = _connector(rows=[("CREATE SEQUENCE SEQ ...;",)])
    asyncio.run(c.get_object_ddl("SEQ", "sequences"))
    sql, _ = c._conn._cursor.calls[0]
    assert sql == "SELECT GET_DDL('SEQUENCE', 'PUBLIC.SEQ')"


def test_function_issues_get_ddl_function():
    c = _connector(rows=[("CREATE FUNCTION CALC() ...;",)])
    asyncio.run(c.get_object_ddl("CALC", "functions"))
    sql, _ = c._conn._cursor.calls[0]
    assert sql == "SELECT GET_DDL('FUNCTION', 'PUBLIC.CALC')"


def test_procedure_issues_get_ddl_procedure():
    c = _connector(rows=[("CREATE PROCEDURE DO_IT() ...;",)])
    asyncio.run(c.get_object_ddl("DO_IT", "procedures"))
    sql, _ = c._conn._cursor.calls[0]
    assert sql == "SELECT GET_DDL('PROCEDURE', 'PUBLIC.DO_IT')"


def test_table_delegates_to_get_ddl():
    c = _connector()

    async def _fake_get_ddl(name, schema=None):
        return f"CREATE TABLE {name} (id NUMBER);"

    c.get_ddl = _fake_get_ddl
    ddl = asyncio.run(c.get_object_ddl("ORDERS", "tables"))
    assert ddl == "CREATE TABLE ORDERS (id NUMBER);"
    assert c._conn._cursor.calls == []  # delegated, no GET_DDL query


def test_missing_object_raises():
    c = _connector(rows=[])
    with pytest.raises(ValueError, match="views object not found: PUBLIC.GONE"):
        asyncio.run(c.get_object_ddl("GONE", "views"))


def test_empty_ddl_string_raises():
    c = _connector(rows=[("",)])
    with pytest.raises(ValueError, match="views object not found: PUBLIC.EMPTY"):
        asyncio.run(c.get_object_ddl("EMPTY", "views"))
