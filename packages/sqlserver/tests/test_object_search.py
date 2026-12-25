"""SQL Server SupportsObjectSearch — catalog scan + ranked merge.

Fakes ``_execute_stats_query`` to return a queued result set per call (the four
catalog scans happen in a fixed order: tables/views, procs/functions,
sequences, columns). Asserts the scan SQL, the row→DbObject mapping per source,
and that the merged result is ranked + capped.
"""

import asyncio

from datalic_db_core import MATCH_EXACT, SupportsObjectSearch
from datalic_sqlserver.connector import SQLServerConnector


class _Recorder:
    """Returns a queued result set per call; records (sql, params) for each."""

    def __init__(self, result_sets):
        self._queue = list(result_sets)
        self.calls: list[tuple[str, list | None]] = []

    async def __call__(self, query, params=None):
        self.calls.append((query, params))
        return self._queue.pop(0) if self._queue else []


def _connector(result_sets):
    conn = SQLServerConnector({"database": "test"})
    conn._execute_stats_query = _Recorder(result_sets)  # type: ignore[method-assign]
    return conn


# Order matches search_objects: tables/views, procs/functions, sequences, columns.
def _sets(tables=None, procs=None, sequences=None, columns=None):
    return [tables or [], procs or [], sequences or [], columns or []]


def test_connector_satisfies_protocol():
    assert isinstance(_connector(_sets()), SupportsObjectSearch)


def test_scans_like_with_pattern_and_cap():
    conn = _connector(_sets())
    asyncio.run(conn.search_objects("ord", limit=10))
    sql, params = conn._execute_stats_query.calls[0]
    assert "LIKE ?" in sql and "TOP (?)" in sql
    assert params == [200, "%ord%"]


def test_table_vs_view_category_from_object_type():
    conn = _connector(_sets(tables=[
        {"name": "orders", "ns": "dbo", "tt": "U"},
        {"name": "v_orders", "ns": "dbo", "tt": "V"},
    ]))
    hits = asyncio.run(conn.search_objects("orders"))
    by_name = {h.name: h.category for h in hits}
    assert by_name == {"orders": "tables", "v_orders": "views"}


def test_procedure_vs_function_from_object_type():
    conn = _connector(_sets(procs=[
        {"name": "do_it", "ns": "dbo", "tt": "P"},
        {"name": "fn_total", "ns": "dbo", "tt": "FN"},
        {"name": "tf_rows", "ns": "dbo", "tt": "TF"},
    ]))
    hits = asyncio.run(conn.search_objects("it"))
    by_name = {h.name: h.category for h in hits}
    assert by_name == {"do_it": "procedures", "fn_total": "functions", "tf_rows": "functions"}


def test_column_hit_carries_table_in_meta():
    conn = _connector(_sets(columns=[
        {"name": "order_id", "ns": "dbo", "tbl": "line_items"},
    ]))
    hit = asyncio.run(conn.search_objects("order"))[0]
    assert hit.category == "columns"
    assert hit.meta["table"] == "line_items"


def test_sequence_hits_mapped():
    conn = _connector(_sets(sequences=[{"name": "order_seq", "ns": "sales"}]))
    hit = asyncio.run(conn.search_objects("seq"))[0]
    assert hit.category == "sequences" and hit.native_type == "SEQUENCE"
    assert hit.namespace == "sales"


def test_results_are_ranked_across_sources():
    # An exact column match should outrank a substring table match.
    conn = _connector(_sets(
        tables=[{"name": "customer_status", "ns": "dbo", "tt": "U"}],
        columns=[{"name": "status", "ns": "dbo", "tbl": "orders"}],
    ))
    hits = asyncio.run(conn.search_objects("status"))
    assert hits[0].name == "status" and hits[0].meta["match"] == MATCH_EXACT


def test_limit_caps_final_result():
    conn = _connector(_sets(tables=[
        {"name": f"orders_{i}", "ns": "dbo", "tt": "U"} for i in range(20)
    ]))
    hits = asyncio.run(conn.search_objects("orders", limit=5))
    assert len(hits) == 5
