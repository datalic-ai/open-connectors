"""Redshift SupportsObjectDDL — per-object DDL composition.

Uses a fake `_execute_stats_query` that records the composed SQL and returns
canned rows (no live Redshift), mirroring the object-list test. Asserts the
non-DDL / unknown guard rejects before any query, the view body wrapped
in a CREATE OR REPLACE VIEW header, the table delegation to the host get_ddl,
and the missing-object ValueError. Redshift only renders DDL for tables/views;
functions, procedures and matviews are intentionally out of scope (no
pg_get_functiondef, no reliable matview definition catalog).
"""

import asyncio

import pytest

from datalic_db_core import SupportsObjectDDL

from datalic_redshift.objects import RedshiftObjectDDLMixin


class _FakeRedshift(RedshiftObjectDDLMixin):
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
    assert isinstance(_FakeRedshift(), SupportsObjectDDL)


def test_non_ddl_category_raises_without_touching_db():
    c = _FakeRedshift()
    with pytest.raises(ValueError, match="no DDL for object category: functions"):
        _run(c.get_object_ddl("calc", "functions"))
    assert c.calls == []  # rejected before any query


def test_matview_has_no_ddl_on_redshift():
    c = _FakeRedshift()
    with pytest.raises(ValueError, match="no DDL for object category: matviews"):
        _run(c.get_object_ddl("mv_daily", "matviews"))
    assert c.calls == []


def test_unknown_category_raises_without_touching_db():
    c = _FakeRedshift()
    with pytest.raises(ValueError, match="no DDL for object category: bogus"):
        _run(c.get_object_ddl("x", "bogus"))
    assert c.calls == []


def test_view_wraps_viewdef_in_create():
    c = _FakeRedshift({"pg_get_viewdef": [{"body": "SELECT id FROM orders WHERE active;"}]})
    ddl = _run(c.get_object_ddl("v_active", "views", namespace="sales"))
    sql = c.calls[0]
    assert "pg_get_viewdef(c.oid, true)" in sql
    assert "n.nspname = 'sales'" in sql and "c.relname = 'v_active'" in sql
    assert "c.relkind = 'v'" in sql
    assert ddl == 'CREATE OR REPLACE VIEW "sales"."v_active" AS\nSELECT id FROM orders WHERE active;'


def test_view_defaults_to_connection_schema():
    c = _FakeRedshift({"pg_get_viewdef": [{"body": "SELECT 1;"}]})
    ddl = _run(c.get_object_ddl("v_one", "views"))
    assert "n.nspname = 'public'" in c.calls[0]
    assert ddl.startswith('CREATE OR REPLACE VIEW "public"."v_one" AS')


def test_missing_view_raises():
    c = _FakeRedshift()  # no rows for any marker
    with pytest.raises(ValueError, match="view not found: public.gone"):
        _run(c.get_object_ddl("gone", "views"))


def test_table_delegates_to_get_ddl():
    c = _FakeRedshift()

    async def _fake_get_ddl(name, schema=None):
        return f"CREATE TABLE {schema}.{name} (id int);"

    c.get_ddl = _fake_get_ddl
    ddl = _run(c.get_object_ddl("orders", "tables", namespace="sales"))
    assert ddl == "CREATE TABLE sales.orders (id int);"
    assert c.calls == []  # delegated, no object-DDL query


def test_table_without_host_get_ddl_raises():
    c = _FakeRedshift()  # no get_ddl attribute on the bare mixin
    with pytest.raises(ValueError, match="no DDL for object category: tables"):
        _run(c.get_object_ddl("orders", "tables"))
    assert c.calls == []
