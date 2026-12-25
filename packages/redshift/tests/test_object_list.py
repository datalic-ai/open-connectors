"""Redshift SupportsObjectList — pins the per-dialect object catalog.

Uses a fake `_execute_stats_query` that records the composed SQL and returns
canned rows (no live Redshift), mirroring the db-core base mixin tests. Asserts
the Redshift taxonomy, the unknown-category guard, the ANSI tables query
scoped to the schema, and the Redshift-specific STV_MV_INFO matview listing.
"""

import asyncio

import pytest

from datalic_db_core import DbObject, SupportsObjectList

from datalic_redshift.objects import RedshiftObjectListMixin


class _FakeRedshift(RedshiftObjectListMixin):
    """Minimal driver: records SQL, returns rows keyed by a substring match."""

    def __init__(self, rows_by_marker=None):
        self._schema = "public"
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


def test_satisfies_protocol():
    assert isinstance(_FakeRedshift(), SupportsObjectList)


def test_categories_are_the_redshift_taxonomy():
    cats = _run(_FakeRedshift().list_object_categories())
    assert [c.key for c in cats] == [
        "schemas",
        "tables",
        "views",
        "matviews",
        "functions",
        "procedures",
    ]


def test_unknown_category_raises():
    with pytest.raises(ValueError, match="unknown object category: bogus"):
        _run(_FakeRedshift().list_objects("bogus"))


def test_tables_compose_ansi_information_schema_query_scoped_to_schema():
    c = _FakeRedshift({"information_schema.tables": [{"table_name": "orders"}]})
    objs = _run(c.list_objects("tables"))
    assert c.calls[0] == (
        "SELECT table_name FROM information_schema.tables "
        "WHERE table_schema = 'public' AND table_type = 'BASE TABLE' "
        "ORDER BY table_name"
    )
    assert objs == [
        DbObject("orders", "tables", namespace="public", native_type="BASE TABLE")
    ]


def test_matviews_query_stv_mv_info():
    c = _FakeRedshift({"stv_mv_info": [{"name": "mv_daily_sales"}]})
    objs = _run(c.list_objects("matviews", namespace="sales"))
    assert c.calls[0] == (
        "SELECT name FROM stv_mv_info WHERE schema = 'sales' ORDER BY name"
    )
    assert objs == [
        DbObject(
            "mv_daily_sales", "matviews", namespace="sales",
            native_type="MATERIALIZED VIEW",
        )
    ]


def test_functions_and_procedures_read_pg_proc_by_prokind():
    c = _FakeRedshift({"pg_proc": [{"proname": "calc"}]})
    fns = _run(c.list_objects("functions"))
    assert "p.prokind = 'f'" in c.calls[0]
    assert fns == [DbObject("calc", "functions", namespace="public", native_type="FUNCTION")]

    c2 = _FakeRedshift({"pg_proc": [{"proname": "load_etl"}]})
    procs = _run(c2.list_objects("procedures"))
    assert "p.prokind = 'p'" in c2.calls[0]
    assert procs == [
        DbObject("load_etl", "procedures", namespace="public", native_type="PROCEDURE")
    ]
