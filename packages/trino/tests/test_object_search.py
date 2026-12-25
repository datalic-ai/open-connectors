"""TrinoObjectSearchMixin — information_schema scan + ranked merge.

A fake ``_execute_stats_query`` returns a queued result set per call (the two
scans happen in a fixed order: tables, columns) and records the SQL. Asserts
the case-insensitive LOWER(...) LIKE scan, the row->DbObject mapping per source
(table_type drives tables/views/matviews; columns carry meta["table"]), and
that the merged result is ranked + capped. One test confirms the real connector
satisfies ``SupportsObjectSearch``.
"""

import asyncio

from datalic_db_core import MATCH_EXACT, SupportsObjectSearch
from datalic_trino.connector import TrinoConnector
from datalic_trino.objects import TrinoObjectSearchMixin


class _FakeTrino(TrinoObjectSearchMixin):
    """Returns a queued result set per call (tables, then columns); records SQL."""

    def __init__(self, result_sets):
        self._schema = "default"
        self._catalog = "memory"
        self._queue = list(result_sets)
        self.calls = []

    async def _execute_stats_query(self, query, params=None):
        self.calls.append(query)
        return self._queue.pop(0) if self._queue else []


def _run(coro):
    return asyncio.new_event_loop().run_until_complete(coro)


# Order matches search_objects: tables, columns.
def _sets(tables=None, columns=None):
    return [tables or [], columns or []]


def test_real_connector_satisfies_protocol():
    conn = TrinoConnector({"host": "localhost", "catalog": "memory", "schema": "default"})
    assert isinstance(conn, SupportsObjectSearch)


def test_scan_lowercases_both_sides_and_caps():
    c = _FakeTrino(_sets())
    _run(c.search_objects("ORD", limit=10))
    # Trino LIKE is case-sensitive — the column is lowered and the pattern is
    # the lowered query, so an uppercase query still matches.
    assert "LOWER(table_name) LIKE '%ord%'" in c.calls[0]
    assert "LIMIT 200" in c.calls[0]


def test_table_type_maps_to_category():
    c = _FakeTrino(_sets(tables=[
        {"table_name": "orders", "table_schema": "default", "table_type": "BASE TABLE"},
        {"table_name": "v_orders", "table_schema": "default", "table_type": "VIEW"},
        {"table_name": "mv_orders", "table_schema": "default", "table_type": "MATERIALIZED VIEW"},
    ]))
    hits = _run(c.search_objects("orders"))
    by_name = {h.name: h.category for h in hits}
    assert by_name == {"orders": "tables", "v_orders": "views", "mv_orders": "matviews"}


def test_column_hit_carries_table_in_meta():
    c = _FakeTrino(_sets(columns=[
        {"column_name": "order_id", "table_schema": "default", "table_name": "line_items"},
    ]))
    hit = _run(c.search_objects("order"))[0]
    assert hit.category == "columns"
    assert hit.meta["table"] == "line_items"


def test_results_are_ranked_across_sources():
    # An exact column match should outrank a substring table match.
    c = _FakeTrino(_sets(
        tables=[{"table_name": "customer_status", "table_schema": "default", "table_type": "BASE TABLE"}],
        columns=[{"column_name": "status", "table_schema": "default", "table_name": "orders"}],
    ))
    hits = _run(c.search_objects("status"))
    assert hits[0].name == "status" and hits[0].meta["match"] == MATCH_EXACT


def test_limit_caps_final_result():
    c = _FakeTrino(_sets(tables=[
        {"table_name": f"orders_{i}", "table_schema": "default", "table_type": "BASE TABLE"}
        for i in range(20)
    ]))
    hits = _run(c.search_objects("orders", limit=5))
    assert len(hits) == 5
