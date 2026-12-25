"""BigQuery SupportsObjectSearch — dataset catalog scan + ranked merge.

Fake execute() that returns a queued result set per call (the three catalog
scans happen in a fixed order: tables, columns, routines). Asserts the
case-insensitive LIKE scan SQL, the row→DbObject mapping per source, and that
the merged result is ranked + capped.
"""

import asyncio

from datalic_db_core import MATCH_EXACT, SupportsObjectSearch
from datalic_bigquery import BigQueryConnector


def _conn_capturing(tables=None, columns=None, routines=None):
    """A connector whose execute() records SQL and pops a queued result set.

    Order matches search_objects: tables, columns, routines.
    """
    captured: list[str] = []
    queue = [tables or [], columns or [], routines or []]

    class _Fake(BigQueryConnector):
        async def execute(self, query, max_rows=1000):  # type: ignore[override]
            captured.append(query)

            class _Resp:
                pass

            resp = _Resp()
            resp.rows = queue.pop(0) if queue else []
            return resp

    conn = _Fake({"project": "p", "dataset": "ds"})
    return conn, captured


def test_connector_satisfies_protocol():
    conn = BigQueryConnector({"project": "p", "dataset": "ds"})
    assert isinstance(conn, SupportsObjectSearch)


def test_scan_is_case_insensitive_dataset_scoped_and_capped():
    conn, captured = _conn_capturing()
    asyncio.run(conn.search_objects("Ord", limit=10))
    sql = captured[0]
    assert "`ds`.INFORMATION_SCHEMA.TABLES" in sql
    # BigQuery LIKE is case-sensitive, so the column is lowered and the pattern
    # is already lowercased.
    assert "LOWER(table_name) LIKE '%ord%'" in sql
    assert "LIMIT 200" in sql


def test_table_type_maps_to_object_list_category():
    conn, _ = _conn_capturing(tables=[
        {"table_name": "orders", "table_type": "BASE TABLE"},
        {"table_name": "v_orders", "table_type": "VIEW"},
        {"table_name": "mv_orders", "table_type": "MATERIALIZED VIEW"},
        {"table_name": "ext_orders", "table_type": "EXTERNAL"},
    ])
    hits = asyncio.run(conn.search_objects("orders"))
    by_name = {h.name: h.category for h in hits}
    assert by_name == {
        "orders": "tables",
        "v_orders": "views",
        "mv_orders": "matviews",
        "ext_orders": "external_tables",
    }


def test_column_hit_carries_table_in_meta():
    conn, _ = _conn_capturing(columns=[
        {"column_name": "order_id", "table_name": "line_items"},
    ])
    hit = asyncio.run(conn.search_objects("order"))[0]
    assert hit.category == "columns"
    assert hit.meta["table"] == "line_items"


def test_routine_hit_carries_routine_type():
    conn, _ = _conn_capturing(routines=[
        {"routine_name": "calc_total", "routine_type": "FUNCTION"},
    ])
    hit = asyncio.run(conn.search_objects("calc"))[0]
    assert hit.category == "routines"
    assert hit.native_type == "FUNCTION"


def test_results_are_ranked_across_sources():
    # An exact column match should outrank a substring table match.
    conn, _ = _conn_capturing(
        tables=[{"table_name": "customer_status", "table_type": "BASE TABLE"}],
        columns=[{"column_name": "status", "table_name": "orders"}],
    )
    hits = asyncio.run(conn.search_objects("status"))
    assert hits[0].name == "status" and hits[0].meta["match"] == MATCH_EXACT


def test_limit_caps_final_result():
    conn, _ = _conn_capturing(tables=[
        {"table_name": f"orders_{i}", "table_type": "BASE TABLE"} for i in range(20)
    ])
    hits = asyncio.run(conn.search_objects("orders", limit=5))
    assert len(hits) == 5
