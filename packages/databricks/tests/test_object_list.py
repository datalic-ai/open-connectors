"""Databricks SupportsObjectList: Unity Catalog object taxonomy.

No live warehouse — the connector's async _execute_stats_query is faked to
record composed SQL and return canned rows, so we can pin the catalog-qualified
information_schema queries + SHOW CATALOGS without a server.
"""

import asyncio

from datalic_db_core import DbObject, ObjectCategory, SupportsObjectList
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


def test_connector_satisfies_object_list_protocol():
    c = _connector()
    assert isinstance(c, SupportsObjectList)


def test_category_keys_and_order():
    c = _connector()
    cats = asyncio.run(c.list_object_categories())
    assert all(isinstance(x, ObjectCategory) for x in cats)
    assert [x.key for x in cats] == [
        "catalogs", "schemas", "tables", "views", "functions", "volumes"
    ]


def test_unknown_category_raises():
    c = _connector()
    try:
        asyncio.run(c.list_objects("bogus"))
        assert False, "expected ValueError"
    except ValueError as e:
        assert "unknown object category: bogus" in str(e)


def test_catalogs_runs_show_catalogs():
    c = _connector(rows=[{"catalog": "main"}, {"catalog": "dev"}])
    objs = asyncio.run(c.list_objects("catalogs"))
    assert c.calls[0] == "SHOW CATALOGS"
    assert [o.name for o in objs] == ["main", "dev"]
    assert objs[0].category == "catalogs"
    assert objs[0].native_type == "CATALOG"


def test_catalogs_ignores_namespace_arg():
    c = _connector(rows=[{"catalog": "main"}])
    asyncio.run(c.list_objects("catalogs", namespace="ignored"))
    assert c.calls[0] == "SHOW CATALOGS"


def test_schemas_query_is_catalog_qualified():
    c = _connector(rows=[{"schema_name": "sales"}])
    asyncio.run(c.list_objects("schemas"))
    assert c.calls[0] == (
        "SELECT schema_name FROM main.information_schema.schemata "
        "ORDER BY schema_name"
    )


def test_tables_query_scoped_to_schema():
    c = _connector(rows=[{"table_name": "orders"}])
    objs = asyncio.run(c.list_objects("tables"))
    sql = c.calls[0]
    assert "FROM main.information_schema.tables" in sql
    assert "WHERE table_schema = 'sales'" in sql
    assert "table_type IN ('MANAGED','EXTERNAL','BASE TABLE')" in sql
    assert objs[0].name == "orders"
    assert objs[0].namespace == "sales"
    assert objs[0].native_type == "TABLE"


def test_tables_honours_explicit_namespace():
    c = _connector(rows=[])
    asyncio.run(c.list_objects("tables", namespace="hr"))
    assert "WHERE table_schema = 'hr'" in c.calls[0]


def test_views_query_hits_information_schema_views():
    c = _connector(rows=[{"table_name": "v_revenue"}])
    objs = asyncio.run(c.list_objects("views"))
    sql = c.calls[0]
    assert "FROM main.information_schema.views" in sql
    assert "WHERE table_schema = 'sales'" in sql
    assert objs[0].native_type == "VIEW"


def test_functions_query_hits_routines():
    c = _connector(rows=[{"routine_name": "calc_tax"}])
    objs = asyncio.run(c.list_objects("functions"))
    sql = c.calls[0]
    assert "FROM main.information_schema.routines" in sql
    assert "WHERE routine_schema = 'sales'" in sql
    assert objs[0].name == "calc_tax"
    assert objs[0].native_type == "FUNCTION"


def test_volumes_query_hits_information_schema_volumes():
    c = _connector(rows=[{"volume_name": "raw_files"}])
    objs = asyncio.run(c.list_objects("volumes"))
    sql = c.calls[0]
    assert "FROM main.information_schema.volumes" in sql
    assert "WHERE volume_schema = 'sales'" in sql
    assert objs[0].name == "raw_files"
    assert objs[0].native_type == "VOLUME"


def test_objects_are_dbobjects():
    c = _connector(rows=[{"table_name": "orders"}])
    objs = asyncio.run(c.list_objects("tables"))
    assert all(isinstance(o, DbObject) for o in objs)
