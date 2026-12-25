"""DuckDB SupportsObjectSearch — catalog scan + ranked merge.

Fakes ``_execute_stats_query`` to return a queued result set per call (the four
scans run in a fixed order: tables, columns, functions, sequences — no live DB).
Asserts the ILIKE scan SQL, the row→DbObject mapping per source, and that the
merged result is ranked + capped to the caller's limit.
"""

import asyncio

from datalic_db_core import MATCH_EXACT, SupportsObjectSearch
from datalic_duckdb.connector import DuckDBConnector


class _FakeStats:
    def __init__(self, result_sets):
        self._queue = list(result_sets)
        self.calls = []

    async def __call__(self, sql, params=None):
        self.calls.append((sql, params))
        return self._queue.pop(0) if self._queue else []


def _connector(result_sets):
    conn = DuckDBConnector.__new__(DuckDBConnector)
    conn._schema = "main"
    conn._execute_stats_query = _FakeStats(result_sets)
    return conn


# Order matches search_objects: tables, columns, functions, sequences.
def _sets(tables=None, columns=None, functions=None, sequences=None):
    return [tables or [], columns or [], functions or [], sequences or []]


def test_connector_satisfies_protocol():
    assert isinstance(_connector(_sets()), SupportsObjectSearch)


def test_scans_ilike_with_pattern_and_cap():
    conn = _connector(_sets())
    asyncio.run(conn.search_objects("ord", limit=10))
    sql, params = conn._execute_stats_query.calls[0]
    assert "ILIKE ?" in sql
    assert params == ["%ord%", 200]


def test_table_vs_view_category_from_table_type():
    conn = _connector(_sets(tables=[
        {"name": "orders", "ns": "main", "tt": "BASE TABLE"},
        {"name": "v_orders", "ns": "main", "tt": "VIEW"},
    ]))
    hits = asyncio.run(conn.search_objects("orders"))
    by_name = {h.name: h.category for h in hits}
    assert by_name == {"orders": "tables", "v_orders": "views"}


def test_column_hit_carries_table_in_meta():
    conn = _connector(_sets(columns=[
        {"name": "order_id", "ns": "main", "tbl": "line_items"},
    ]))
    hit = asyncio.run(conn.search_objects("order"))[0]
    assert hit.category == "columns"
    assert hit.meta["table"] == "line_items"


def test_function_and_sequence_mapped():
    conn = _connector(_sets(
        functions=[{"name": "add_one", "ns": "main"}],
        sequences=[{"name": "seq_id", "ns": "main"}],
    ))
    hits = asyncio.run(conn.search_objects("a"))
    by_name = {h.name: h.category for h in hits}
    assert by_name["add_one"] == "functions"
    assert by_name["seq_id"] == "sequences"


def test_results_are_ranked_across_sources():
    # An exact column match should outrank a substring table match.
    conn = _connector(_sets(
        tables=[{"name": "customer_status", "ns": "main", "tt": "BASE TABLE"}],
        columns=[{"name": "status", "ns": "main", "tbl": "orders"}],
    ))
    hits = asyncio.run(conn.search_objects("status"))
    assert hits[0].name == "status"
    assert hits[0].meta["match"] == MATCH_EXACT


def test_limit_caps_final_result():
    conn = _connector(_sets(tables=[
        {"name": f"orders_{i}", "ns": "main", "tt": "BASE TABLE"} for i in range(20)
    ]))
    hits = asyncio.run(conn.search_objects("orders", limit=5))
    assert len(hits) == 5
