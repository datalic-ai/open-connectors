"""Redshift SupportsObjectSearch — catalog scan + ranked merge.

Fake `_execute_stats_query` returns a queued result set per call (the three
catalog scans run in a fixed order: tables/views, columns, procs). Asserts the
ILIKE scan SQL + cap, the row->DbObject mapping per source, and that the merged
result is ranked + capped. No live Redshift.
"""

import asyncio


from datalic_db_core import MATCH_EXACT, SupportsObjectSearch

from datalic_redshift.objects import RedshiftObjectSearchMixin


class _FakeRedshift(RedshiftObjectSearchMixin):
    """Minimal driver: records SQL, pops a queued result set per call."""

    def __init__(self, result_sets):
        self._schema = "public"
        self.calls = []
        self._queue = list(result_sets)

    async def _execute_stats_query(self, query, params=None):
        self.calls.append(query)
        return self._queue.pop(0) if self._queue else []


def _run(coro):
    return asyncio.new_event_loop().run_until_complete(coro)


# Order matches search_objects: tables/views, columns, procs.
def _sets(tables=None, columns=None, procs=None):
    return [tables or [], columns or [], procs or []]


def test_satisfies_protocol():
    assert isinstance(_FakeRedshift(_sets()), SupportsObjectSearch)


def test_scans_ilike_with_pattern_and_cap():
    c = _FakeRedshift(_sets())
    _run(c.search_objects("ord", limit=10))
    sql = c.calls[0]
    assert "ILIKE '%ord%'" in sql and "LIMIT 200" in sql
    assert "table_schema NOT IN ('pg_catalog', 'information_schema')" in sql


def test_table_and_view_categories_mapped_from_table_type():
    c = _FakeRedshift(_sets(tables=[
        {"name": "orders", "ns": "public", "tt": "BASE TABLE"},
        {"name": "v_orders", "ns": "public", "tt": "VIEW"},
    ]))
    hits = _run(c.search_objects("orders"))
    by_name = {h.name: h.category for h in hits}
    assert by_name == {"orders": "tables", "v_orders": "views"}


def test_column_hit_carries_table_in_meta():
    c = _FakeRedshift(_sets(columns=[
        {"name": "order_id", "ns": "public", "tbl": "line_items"},
    ]))
    hit = _run(c.search_objects("order"))[0]
    assert hit.category == "columns"
    assert hit.meta["table"] == "line_items"


def test_function_vs_procedure_from_prokind():
    c = _FakeRedshift(_sets(procs=[
        {"name": "calc_total", "ns": "public", "kind": "f"},
        {"name": "calc_runner", "ns": "public", "kind": "p"},
    ]))
    hits = _run(c.search_objects("calc"))
    by_name = {h.name: h.category for h in hits}
    assert by_name == {"calc_total": "functions", "calc_runner": "procedures"}


def test_results_are_ranked_across_sources():
    # An exact column match should outrank a substring table match.
    c = _FakeRedshift(_sets(
        tables=[{"name": "customer_status", "ns": "public", "tt": "BASE TABLE"}],
        columns=[{"name": "status", "ns": "public", "tbl": "orders"}],
    ))
    hits = _run(c.search_objects("status"))
    assert hits[0].name == "status" and hits[0].meta["match"] == MATCH_EXACT


def test_limit_caps_final_result():
    c = _FakeRedshift(_sets(tables=[
        {"name": f"orders_{i}", "ns": "public", "tt": "BASE TABLE"} for i in range(20)
    ]))
    hits = _run(c.search_objects("orders", limit=5))
    assert len(hits) == 5
