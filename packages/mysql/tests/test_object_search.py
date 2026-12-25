"""Tests for MySQLConnector's SupportsObjectSearch — mixed in from
MySQLObjectSearchMixin.

Pins the four information_schema scans (tables, columns, routines, triggers)
issued in a fixed order, scoped to the connection's database with a LIKE
pattern and per-source cap, the row→DbObject category mapping per source
(table_type → tables/views, routine_type → functions/procedures, columns carry
meta["table"]), and that the merged result is ranked + capped to the caller's
limit. A fake _execute_stats_query dequeues a result set per call and records
the composed SQL, so no live MySQL is needed.
"""

from __future__ import annotations

import asyncio

from datalic_db_core import MATCH_EXACT, SupportsObjectSearch
from datalic_mysql import MySQLConnector


def _run(coro):
    return asyncio.new_event_loop().run_until_complete(coro)


# Order matches search_objects: tables, columns, routines, triggers.
def _sets(tables=None, columns=None, routines=None, triggers=None):
    return [tables or [], columns or [], routines or [], triggers or []]


def _conn(result_sets) -> MySQLConnector:
    c = MySQLConnector({"database": "shop"})
    c.calls = []
    queue = list(result_sets)

    async def _fake(query: str, params=None):
        c.calls.append((query, params))
        return queue.pop(0) if queue else []

    c._execute_stats_query = _fake  # type: ignore[method-assign]
    return c


def test_satisfies_protocol():
    assert isinstance(_conn(_sets()), SupportsObjectSearch)


def test_scans_like_scoped_to_database_with_pattern_and_cap():
    c = _conn(_sets())
    _run(c.search_objects("ord", limit=10))
    sql, params = c.calls[0]
    assert "information_schema.tables" in sql
    assert "table_schema = 'shop'" in sql
    assert "LIKE %s" in sql and "LIMIT 200" in sql
    assert params == ["%ord%"]


def test_table_type_maps_to_tables_or_views():
    c = _conn(_sets(tables=[
        {"table_name": "orders", "table_schema": "shop", "table_type": "BASE TABLE"},
        {"table_name": "v_orders", "table_schema": "shop", "table_type": "VIEW"},
    ]))
    hits = _run(c.search_objects("orders"))
    by_name = {h.name: h.category for h in hits}
    assert by_name == {"orders": "tables", "v_orders": "views"}


def test_column_hit_carries_table_in_meta():
    c = _conn(_sets(columns=[
        {"column_name": "order_id", "table_schema": "shop", "table_name": "line_items"},
    ]))
    hit = _run(c.search_objects("order"))[0]
    assert hit.category == "columns"
    assert hit.meta["table"] == "line_items"


def test_routine_type_maps_to_function_or_procedure():
    c = _conn(_sets(routines=[
        {"routine_name": "fn_total", "routine_schema": "shop", "routine_type": "FUNCTION"},
        {"routine_name": "sp_runner", "routine_schema": "shop", "routine_type": "PROCEDURE"},
    ]))
    hits = _run(c.search_objects("total"))
    by_name = {h.name: h.category for h in hits}
    assert by_name == {"fn_total": "functions", "sp_runner": "procedures"}


def test_trigger_hit_carries_table_in_meta():
    c = _conn(_sets(triggers=[
        {"trigger_name": "trg_audit", "trigger_schema": "shop", "event_object_table": "orders"},
    ]))
    hit = _run(c.search_objects("audit"))[0]
    assert hit.category == "triggers"
    assert hit.meta["table"] == "orders"


def test_results_are_ranked_across_sources():
    # An exact column match should outrank a substring table match.
    c = _conn(_sets(
        tables=[{"table_name": "customer_status", "table_schema": "shop", "table_type": "BASE TABLE"}],
        columns=[{"column_name": "status", "table_schema": "shop", "table_name": "orders"}],
    ))
    hits = _run(c.search_objects("status"))
    assert hits[0].name == "status" and hits[0].meta["match"] == MATCH_EXACT


def test_limit_caps_final_result():
    c = _conn(_sets(tables=[
        {"table_name": f"orders_{i}", "table_schema": "shop", "table_type": "BASE TABLE"}
        for i in range(20)
    ]))
    hits = _run(c.search_objects("orders", limit=5))
    assert len(hits) == 5
