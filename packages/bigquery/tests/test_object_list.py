"""Object-browser catalog contract for BigQuery (`SupportsObjectList`).

Pins BigQuery's OWN object taxonomy and the dataset-qualified
INFORMATION_SCHEMA SQL each category composes. BigQuery's catalog is
per-dataset (``\\`<dataset>\\`.INFORMATION_SCHEMA.TABLES``), not a flat scan,
and materialized views / external tables are distinct ``table_type`` filters
on the TABLES view.
"""

import asyncio

import pytest

from datalic_db_core.objects import SupportsObjectList
from datalic_bigquery import BigQueryConnector


def _conn_capturing(rows=None):
    """A connector whose execute() records SQL and returns canned rows.

    Overrides execute (not the client) so the test pins the SQL the mixin
    composes, independent of the real query-wrapping path.
    """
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


def test_implements_supports_object_list():
    conn = BigQueryConnector({"project": "p", "dataset": "ds"})
    assert isinstance(conn, SupportsObjectList)


def test_category_keys_are_bigquery_taxonomy():
    conn = BigQueryConnector({"project": "p", "dataset": "ds"})
    cats = asyncio.run(conn.list_object_categories())
    keys = [c.key for c in cats]
    assert keys == [
        "datasets",
        "tables",
        "views",
        "matviews",
        "routines",
        "models",
        "external_tables",
    ]
    # Scheduled queries are deliberately not a category (no SQL catalog source).
    assert "scheduled_queries" not in keys


def test_unknown_category_raises():
    conn = BigQueryConnector({"project": "p", "dataset": "ds"})
    with pytest.raises(ValueError, match="unknown object category: bogus"):
        asyncio.run(conn.list_objects("bogus"))


def test_datasets_query_hits_schemata():
    conn, captured = _conn_capturing([{"schema_name": "analytics"}])
    objs = asyncio.run(conn.list_objects("datasets"))
    assert "INFORMATION_SCHEMA.SCHEMATA" in captured[0]
    assert objs[0].name == "analytics"
    assert objs[0].category == "datasets"
    assert objs[0].native_type == "DATASET"


def test_tables_filters_base_table_on_tables_view():
    conn, captured = _conn_capturing([{"table_name": "orders"}])
    objs = asyncio.run(conn.list_objects("tables"))
    sql = captured[0]
    assert "`ds`.INFORMATION_SCHEMA.TABLES" in sql
    assert "table_type = 'BASE TABLE'" in sql
    assert objs[0].name == "orders"
    assert objs[0].namespace == "ds"
    assert objs[0].native_type == "TABLE"


def test_views_filters_view_on_tables_view():
    conn, captured = _conn_capturing([{"table_name": "v_sales"}])
    asyncio.run(conn.list_objects("views"))
    sql = captured[0]
    assert "`ds`.INFORMATION_SCHEMA.TABLES" in sql
    assert "table_type = 'VIEW'" in sql


def test_matviews_filters_materialized_view_on_tables_view():
    conn, captured = _conn_capturing([{"table_name": "mv_daily"}])
    objs = asyncio.run(conn.list_objects("matviews"))
    sql = captured[0]
    assert "`ds`.INFORMATION_SCHEMA.TABLES" in sql
    assert "table_type = 'MATERIALIZED VIEW'" in sql
    assert objs[0].native_type == "MATERIALIZED VIEW"


def test_external_tables_filters_external_on_tables_view():
    conn, captured = _conn_capturing([{"table_name": "ext_gcs"}])
    asyncio.run(conn.list_objects("external_tables"))
    sql = captured[0]
    assert "`ds`.INFORMATION_SCHEMA.TABLES" in sql
    assert "table_type = 'EXTERNAL'" in sql


def test_routines_hits_routines_view_and_carries_routine_type():
    conn, captured = _conn_capturing(
        [{"routine_name": "udf_norm", "routine_type": "FUNCTION"}]
    )
    objs = asyncio.run(conn.list_objects("routines"))
    assert "`ds`.INFORMATION_SCHEMA.ROUTINES" in captured[0]
    assert objs[0].name == "udf_norm"
    assert objs[0].native_type == "FUNCTION"


def test_models_hits_models_view():
    conn, captured = _conn_capturing([{"model_name": "churn_model"}])
    objs = asyncio.run(conn.list_objects("models"))
    assert "`ds`.INFORMATION_SCHEMA.MODELS" in captured[0]
    assert objs[0].name == "churn_model"
    assert objs[0].native_type == "MODEL"


def test_namespace_overrides_default_dataset():
    conn, captured = _conn_capturing([{"table_name": "t"}])
    asyncio.run(conn.list_objects("tables", namespace="other_ds"))
    assert "`other_ds`.INFORMATION_SCHEMA.TABLES" in captured[0]
