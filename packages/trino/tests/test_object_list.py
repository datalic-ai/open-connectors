"""TrinoObjectListMixin — object browser catalog for the federating engine.

Pins Trino's category taxonomy (catalogs + the ANSI-common set + matviews +
functions), the unknown-category guard, and the dialect SQL each handler
composes — without a live Trino. A fake ``_execute_stats_query`` records the SQL
and returns canned dict rows (mirroring db-core's base test). One test confirms
the real connector satisfies ``SupportsObjectList``.
"""

import asyncio

import pytest

from datalic_db_core import DbObject, SupportsObjectList
from datalic_trino.connector import TrinoConnector
from datalic_trino.objects import TrinoObjectListMixin


class _FakeTrino(TrinoObjectListMixin):
    """Records composed SQL; returns canned rows keyed by a substring match."""

    def __init__(self, rows_by_marker=None):
        self._schema = "default"
        self.calls = []
        self._rows = rows_by_marker or {}

    async def _execute_stats_query(self, query, params=None):
        self.calls.append(query)
        for marker, rows in self._rows.items():
            if marker in query:
                return rows
        return []


def _run(coro):
    return asyncio.new_event_loop().run_until_complete(coro)


def test_real_connector_satisfies_protocol():
    conn = TrinoConnector({"host": "localhost", "catalog": "memory", "schema": "default"})
    assert isinstance(conn, SupportsObjectList)


def test_categories_returned_in_order():
    cats = _run(_FakeTrino().list_object_categories())
    assert [c.key for c in cats] == [
        "catalogs",
        "schemas",
        "tables",
        "views",
        "matviews",
        "functions",
    ]


def test_unknown_category_raises():
    with pytest.raises(ValueError, match="unknown object category: bogus"):
        _run(_FakeTrino().list_objects("bogus"))


def test_tables_compose_ansi_information_schema_query():
    c = _FakeTrino({"information_schema.tables": [{"table_name": "orders"}]})
    objs = _run(c.list_objects("tables"))
    assert c.calls[0] == (
        "SELECT table_name FROM information_schema.tables "
        "WHERE table_schema = 'default' AND table_type = 'BASE TABLE' "
        "ORDER BY table_name"
    )
    assert objs == [DbObject("orders", "tables", namespace="default", native_type="BASE TABLE")]


def test_catalogs_run_show_catalogs():
    c = _FakeTrino({"SHOW CATALOGS": [{"Catalog": "memory"}, {"Catalog": "hive"}]})
    objs = _run(c.list_objects("catalogs"))
    assert c.calls == ["SHOW CATALOGS"]
    assert [o.name for o in objs] == ["memory", "hive"]
    assert objs[0].category == "catalogs" and objs[0].native_type == "CATALOG"


def test_matviews_filter_materialized_view_table_type():
    c = _FakeTrino({"information_schema.tables": [{"table_name": "mv_daily"}]})
    objs = _run(c.list_objects("matviews"))
    assert c.calls[0] == (
        "SELECT table_name FROM information_schema.tables "
        "WHERE table_schema = 'default' AND table_type = 'MATERIALIZED VIEW' "
        "ORDER BY table_name"
    )
    assert objs == [
        DbObject("mv_daily", "matviews", namespace="default", native_type="MATERIALIZED VIEW")
    ]


def test_functions_run_show_functions_and_dedupe_by_name():
    c = _FakeTrino(
        {
            "SHOW FUNCTIONS": [
                {"Function": "abs"},
                {"Function": "abs"},  # overload — same name, different signature
                {"Function": "concat"},
            ]
        }
    )
    objs = _run(c.list_objects("functions"))
    assert c.calls == ["SHOW FUNCTIONS"]
    assert [o.name for o in objs] == ["abs", "concat"]
    assert objs[0].category == "functions" and objs[0].native_type == "FUNCTION"
