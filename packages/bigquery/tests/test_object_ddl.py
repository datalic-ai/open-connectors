"""BigQuery SupportsObjectDDL — per-object DDL read from INFORMATION_SCHEMA.

Fake execute() (the no-live-DB pattern shared with test_object_list.py): it
records the SQL and returns canned rows, so the test pins which INFORMATION_SCHEMA
``ddl`` column each category reads and that unknown/missing objects raise before
or instead of returning a misleading empty string.
"""

import asyncio

import pytest

from datalic_db_core import SupportsObjectDDL
from datalic_bigquery import BigQueryConnector


def _conn_capturing(rows=None):
    """A connector whose execute() records SQL and returns canned rows."""
    captured: list[str] = []

    class _Fake(BigQueryConnector):
        async def execute(self, query, max_rows=1000):  # type: ignore[override]
            captured.append(query)

            class _Resp:
                pass

            resp = _Resp()
            resp.rows = list(rows or [])
            return resp

    conn = _Fake({"project": "p", "dataset": "ds"})
    return conn, captured


def test_connector_satisfies_protocol():
    conn = BigQueryConnector({"project": "p", "dataset": "ds"})
    assert isinstance(conn, SupportsObjectDDL)


def test_non_ddl_category_raises_without_querying():
    conn, captured = _conn_capturing()
    with pytest.raises(ValueError, match="no DDL for object category: models"):
        asyncio.run(conn.get_object_ddl("churn_model", "models"))
    assert captured == []  # rejected before any query


def test_unknown_category_raises_without_querying():
    conn, captured = _conn_capturing()
    with pytest.raises(ValueError, match="no DDL for object category: bogus"):
        asyncio.run(conn.get_object_ddl("x", "bogus"))
    assert captured == []


def test_table_reads_ddl_column_on_tables_view():
    conn, captured = _conn_capturing([{"ddl": "CREATE TABLE `ds.orders` (...);"}])
    ddl = asyncio.run(conn.get_object_ddl("orders", "tables"))
    sql = captured[0]
    assert "`ds`.INFORMATION_SCHEMA.TABLES" in sql
    assert "SELECT ddl" in sql
    assert "table_name = 'orders'" in sql
    assert ddl == "CREATE TABLE `ds.orders` (...);"


def test_view_reads_ddl_column_on_tables_view():
    conn, captured = _conn_capturing([{"ddl": "CREATE VIEW `ds.v_sales` AS ...;"}])
    asyncio.run(conn.get_object_ddl("v_sales", "views"))
    sql = captured[0]
    assert "`ds`.INFORMATION_SCHEMA.TABLES" in sql
    assert "table_name = 'v_sales'" in sql


def test_matview_reads_ddl_column_on_tables_view():
    conn, captured = _conn_capturing([{"ddl": "CREATE MATERIALIZED VIEW ...;"}])
    asyncio.run(conn.get_object_ddl("mv_daily", "matviews"))
    assert "`ds`.INFORMATION_SCHEMA.TABLES" in captured[0]


def test_external_table_reads_ddl_column_on_tables_view():
    conn, captured = _conn_capturing([{"ddl": "CREATE EXTERNAL TABLE ...;"}])
    asyncio.run(conn.get_object_ddl("ext_gcs", "external_tables"))
    assert "`ds`.INFORMATION_SCHEMA.TABLES" in captured[0]


def test_routine_reads_ddl_column_on_routines_view():
    conn, captured = _conn_capturing([{"ddl": "CREATE FUNCTION `ds.udf_norm`(...);"}])
    ddl = asyncio.run(conn.get_object_ddl("udf_norm", "routines"))
    sql = captured[0]
    assert "`ds`.INFORMATION_SCHEMA.ROUTINES" in sql
    assert "routine_name = 'udf_norm'" in sql
    assert ddl == "CREATE FUNCTION `ds.udf_norm`(...);"


def test_namespace_overrides_default_dataset():
    conn, captured = _conn_capturing([{"ddl": "CREATE TABLE ...;"}])
    asyncio.run(conn.get_object_ddl("orders", "tables", namespace="other_ds"))
    assert "`other_ds`.INFORMATION_SCHEMA.TABLES" in captured[0]


def test_missing_object_raises():
    conn, _ = _conn_capturing(rows=[])  # catalog returned no row
    with pytest.raises(ValueError, match="tables object not found: ds.gone"):
        asyncio.run(conn.get_object_ddl("gone", "tables"))


def test_empty_ddl_column_raises():
    conn, _ = _conn_capturing(rows=[{"ddl": ""}])
    with pytest.raises(ValueError, match="no DDL available for tables object: ds.orders"):
        asyncio.run(conn.get_object_ddl("orders", "tables"))
