"""TrinoObjectDDLMixin — per-object DDL via Trino's native SHOW CREATE.

Pins the SHOW CREATE TABLE / VIEW / MATERIALIZED VIEW SQL each category
composes, the non-DDL guard that rejects before any query, and the
missing-object raise — without a live Trino. A fake ``_execute_stats_query``
records the SQL and returns canned dict rows (mirroring test_object_list.py).
One test confirms the real connector satisfies ``SupportsObjectDDL``.
"""

import asyncio

import pytest

from datalic_db_core import SupportsObjectDDL
from datalic_trino.connector import TrinoConnector
from datalic_trino.objects import TrinoObjectDDLMixin


class _FakeTrino(TrinoObjectDDLMixin):
    """Records composed SQL; returns canned rows keyed by a substring match."""

    def __init__(self, rows_by_marker=None):
        self._schema = "default"
        self._catalog = "memory"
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
    assert isinstance(conn, SupportsObjectDDL)


def test_non_ddl_category_raises_without_querying():
    c = _FakeTrino()
    with pytest.raises(ValueError, match="no DDL for object category: functions"):
        _run(c.get_object_ddl("abs", "functions"))
    assert c.calls == []  # rejected before any query


def test_unknown_category_raises_without_querying():
    c = _FakeTrino()
    with pytest.raises(ValueError, match="no DDL for object category: bogus"):
        _run(c.get_object_ddl("x", "bogus"))
    assert c.calls == []


def test_table_runs_show_create_table_qualified():
    c = _FakeTrino({"SHOW CREATE TABLE": [{"Create Table": "CREATE TABLE memory.default.orders (id integer)"}]})
    ddl = _run(c.get_object_ddl("orders", "tables"))
    assert c.calls == ['SHOW CREATE TABLE "memory"."default"."orders"']
    assert ddl == "CREATE TABLE memory.default.orders (id integer)"


def test_view_runs_show_create_view_with_namespace():
    c = _FakeTrino({"SHOW CREATE VIEW": [{"Create View": "CREATE VIEW memory.sales.v_active AS SELECT 1"}]})
    ddl = _run(c.get_object_ddl("v_active", "views", namespace="sales"))
    assert c.calls == ['SHOW CREATE VIEW "memory"."sales"."v_active"']
    assert ddl == "CREATE VIEW memory.sales.v_active AS SELECT 1"


def test_matview_runs_show_create_materialized_view():
    c = _FakeTrino(
        {"SHOW CREATE MATERIALIZED VIEW": [{"Create Materialized View": "CREATE MATERIALIZED VIEW memory.default.mv_daily AS SELECT 1"}]}
    )
    ddl = _run(c.get_object_ddl("mv_daily", "matviews"))
    assert c.calls == ['SHOW CREATE MATERIALIZED VIEW "memory"."default"."mv_daily"']
    assert ddl.startswith("CREATE MATERIALIZED VIEW memory.default.mv_daily")


def test_missing_object_raises():
    c = _FakeTrino({"SHOW CREATE TABLE": []})  # SHOW CREATE returns no row
    with pytest.raises(ValueError, match="table not found: default.gone"):
        _run(c.get_object_ddl("gone", "tables"))
