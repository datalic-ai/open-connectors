"""Databricks SupportsObjectSearch — information_schema scan + ranked merge.

No live warehouse — _execute_stats_query is faked to return a queued result set
per call (the two scans happen in a fixed order: tables, columns). Asserts the
scan SQL, the row→DbObject mapping per source, and that the merged result is
ranked + capped.
"""

import asyncio

from datalic_db_core import MATCH_EXACT, SupportsObjectSearch
from datalic_databricks.connector import DatabricksConnector


def _connector(result_sets):
    c = DatabricksConnector.__new__(DatabricksConnector)
    c.config = {}
    c._catalog = "main"
    c._schema = "sales"
    c._conn = object()
    c.calls = []
    queue = list(result_sets)

    async def _fake_exec(query, params=None):
        c.calls.append(query)
        return queue.pop(0) if queue else []

    c._execute_stats_query = _fake_exec  # type: ignore[method-assign]
    return c


# Order matches search_objects: tables, columns.
def _sets(tables=None, columns=None):
    return [tables or [], columns or []]


def test_connector_satisfies_protocol():
    assert isinstance(_connector(_sets()), SupportsObjectSearch)


def test_scans_case_insensitive_with_pattern_and_cap():
    c = _connector(_sets())
    asyncio.run(c.search_objects("ord", limit=10))
    sql = c.calls[0]
    assert "FROM main.information_schema.tables" in sql
    assert "LOWER(table_name) LIKE LOWER('%ord%')" in sql
    assert "LIMIT 200" in sql


def test_columns_scan_hits_information_schema_columns():
    c = _connector(_sets())
    asyncio.run(c.search_objects("id"))
    sql = c.calls[1]
    assert "FROM main.information_schema.columns" in sql
    assert "LOWER(column_name) LIKE LOWER('%id%')" in sql


def test_table_vs_view_mapped_from_table_type():
    c = _connector(_sets(tables=[
        {"table_name": "orders", "table_schema": "sales", "table_type": "MANAGED"},
        {"table_name": "v_orders", "table_schema": "sales", "table_type": "VIEW"},
    ]))
    hits = asyncio.run(c.search_objects("orders"))
    by_name = {h.name: h.category for h in hits}
    assert by_name == {"orders": "tables", "v_orders": "views"}


def test_column_hit_carries_table_in_meta():
    c = _connector(_sets(columns=[
        {"column_name": "order_id", "table_schema": "sales", "table_name": "line_items"},
    ]))
    hit = asyncio.run(c.search_objects("order"))[0]
    assert hit.category == "columns"
    assert hit.namespace == "sales"
    assert hit.meta["table"] == "line_items"


def test_results_are_ranked_across_sources():
    # An exact column match should outrank a substring table match.
    c = _connector(_sets(
        tables=[{"table_name": "customer_status", "table_schema": "sales", "table_type": "MANAGED"}],
        columns=[{"column_name": "status", "table_schema": "sales", "table_name": "orders"}],
    ))
    hits = asyncio.run(c.search_objects("status"))
    assert hits[0].name == "status" and hits[0].meta["match"] == MATCH_EXACT


def test_limit_caps_final_result():
    c = _connector(_sets(tables=[
        {"table_name": f"orders_{i}", "table_schema": "sales", "table_type": "MANAGED"}
        for i in range(20)
    ]))
    hits = asyncio.run(c.search_objects("orders", limit=5))
    assert len(hits) == 5


def test_single_quote_in_query_is_escaped():
    c = _connector(_sets())
    asyncio.run(c.search_objects("o'brien"))
    assert "LIKE LOWER('%o''brien%')" in c.calls[0]
