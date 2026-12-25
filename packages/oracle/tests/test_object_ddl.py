"""Oracle SupportsObjectDDL — DBMS_METADATA.GET_DDL composition.

No live database — a fake ``_execute_stats_query`` records the composed SQL and
the bind params, and returns a canned CLOB (a plain str stands in for the LOB).
Asserts the object-type token per category, the owner/name upper-casing, that a
non-DDL category is rejected before any query, and that a missing object raises
rather than returning an empty string.
"""

import asyncio

import pytest

from datalic_db_core import SupportsObjectDDL
from datalic_oracle.connector import OracleConnector


def _connector(*, schema="APP", ddl="CREATE TABLE \"APP\".\"ORDERS\" (ID NUMBER)"):
    c = OracleConnector.__new__(OracleConnector)
    c.config = {}
    c._schema = schema
    c._pool = object()  # truthy so _run_ddl doesn't try to connect()
    c.calls = []

    async def fake_exec(query, params=None):
        c.calls.append((query, params))
        if ddl is None:
            return []
        return [{"DDL": ddl}]

    c._execute_stats_query = fake_exec  # type: ignore[assignment]
    return c


def test_connector_satisfies_protocol():
    assert isinstance(_connector(), SupportsObjectDDL)


def test_non_ddl_category_raises_without_touching_db():
    c = _connector()
    with pytest.raises(ValueError, match="no DDL for object category: indexes"):
        asyncio.run(c.get_object_ddl("idx_orders", "indexes"))
    assert c.calls == []  # rejected before any query


def test_unknown_category_raises_without_touching_db():
    c = _connector()
    with pytest.raises(ValueError, match="no DDL for object category: bogus"):
        asyncio.run(c.get_object_ddl("x", "bogus"))
    assert c.calls == []


def test_table_uses_get_ddl_with_table_object_type():
    c = _connector()
    ddl = asyncio.run(c.get_object_ddl("orders", "tables"))
    query, params = c.calls[-1]
    assert "DBMS_METADATA.GET_DDL" in query
    assert params == {"object_type": "TABLE", "name": "ORDERS", "owner": "APP"}
    assert ddl.startswith("CREATE TABLE")


def test_matview_maps_to_materialized_view_object_type():
    c = _connector(ddl="CREATE MATERIALIZED VIEW ...")
    asyncio.run(c.get_object_ddl("mv_sales", "matviews"))
    _, params = c.calls[-1]
    assert params["object_type"] == "MATERIALIZED_VIEW"
    assert params["name"] == "MV_SALES"


def test_each_category_passes_its_get_ddl_object_type():
    expected = {
        "tables": "TABLE",
        "views": "VIEW",
        "matviews": "MATERIALIZED_VIEW",
        "functions": "FUNCTION",
        "procedures": "PROCEDURE",
        "triggers": "TRIGGER",
        "sequences": "SEQUENCE",
        "packages": "PACKAGE",
    }
    for category, object_type in expected.items():
        c = _connector(ddl="CREATE ...")
        asyncio.run(c.get_object_ddl("obj", category))
        _, params = c.calls[-1]
        assert params["object_type"] == object_type, category


def test_namespace_override_is_uppercased_as_owner():
    c = _connector()
    asyncio.run(c.get_object_ddl("orders", "tables", namespace="reporting"))
    _, params = c.calls[-1]
    assert params["owner"] == "REPORTING"


def test_missing_object_raises():
    c = _connector(ddl=None)
    with pytest.raises(ValueError, match="view not found: APP.GONE"):
        asyncio.run(c.get_object_ddl("gone", "views"))


def test_empty_clob_raises():
    c = _connector(ddl="")
    with pytest.raises(ValueError, match="table not found: APP.ORDERS"):
        asyncio.run(c.get_object_ddl("orders", "tables"))


def test_clob_coerced_to_str():
    class _Lob:
        def __str__(self):
            return "CREATE SEQUENCE ORDER_SEQ"

    c = _connector(ddl=_Lob())
    ddl = asyncio.run(c.get_object_ddl("order_seq", "sequences"))
    assert ddl == "CREATE SEQUENCE ORDER_SEQ"
    assert isinstance(ddl, str)
