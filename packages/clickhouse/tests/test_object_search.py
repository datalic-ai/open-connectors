"""ClickHouse SupportsObjectSearch — system-catalog scan + ranked merge.

Fakes the connector's ``_execute_stats_query`` hook, returning a queued result
set per call (the two scans happen in a fixed order: tables, columns). Asserts
the ILIKE scan SQL is scoped to the connection's database and capped, the
row→DbObject mapping per source, and that the merged result is ranked + capped.
"""

from __future__ import annotations

import asyncio

from datalic_db_core import MATCH_EXACT, SupportsObjectSearch
from datalic_clickhouse import ClickHouseConnector


def _run(coro):
    return asyncio.run(coro)


class _QueueConnector(ClickHouseConnector):
    """Returns canned result sets in scan order; records the SQL issued."""

    def __init__(self, db: str, result_sets: list[list[dict]]):
        super().__init__({"database": db})
        self._queue = list(result_sets)
        self.sql: list[str] = []

    async def _execute_stats_query(self, query, params=None):  # type: ignore[override]
        self.sql.append(query)
        return self._queue.pop(0) if self._queue else []


# Order matches search_objects: tables, columns.
def _sets(tables=None, columns=None):
    return [tables or [], columns or []]


def _conn(result_sets=None, db="analytics") -> _QueueConnector:
    return _QueueConnector(db, result_sets if result_sets is not None else _sets())


# ─── protocol compliance ─────────────────────────────────────────────────────

def test_connector_satisfies_protocol():
    assert isinstance(_conn(), SupportsObjectSearch)


# ─── scan SQL: ILIKE pattern, db scope, per-source cap ───────────────────────

def test_table_scan_is_ilike_scoped_and_capped():
    conn = _conn(_sets())
    _run(conn.search_objects("ord", limit=10))
    table_sql = conn.sql[0]
    assert "system.tables" in table_sql
    assert "name ILIKE '%ord%'" in table_sql
    assert "database = 'analytics'" in table_sql
    assert "LIMIT 200" in table_sql


def test_column_scan_targets_system_columns():
    conn = _conn(_sets())
    _run(conn.search_objects("id"))
    column_sql = conn.sql[1]
    assert "system.columns" in column_sql
    assert "name ILIKE '%id%'" in column_sql
    assert "database = 'analytics'" in column_sql


# ─── row → DbObject mapping per source ───────────────────────────────────────

def test_table_vs_matview_mapped_from_engine():
    conn = _conn(_sets(tables=[
        {"name": "orders", "database": "analytics", "engine": "MergeTree"},
        {"name": "daily_mv", "database": "analytics", "engine": "MaterializedView"},
    ]))
    hits = _run(conn.search_objects("a"))
    by_name = {h.name: h.category for h in hits}
    assert by_name == {"orders": "tables", "daily_mv": "matviews"}
    mv = next(h for h in hits if h.name == "daily_mv")
    assert mv.native_type == "MATERIALIZED VIEW"


def test_column_hit_carries_table_in_meta():
    conn = _conn(_sets(columns=[
        {"name": "order_id", "database": "analytics", "table": "line_items"},
    ]))
    hit = _run(conn.search_objects("order"))[0]
    assert hit.category == "columns"
    assert hit.namespace == "analytics"
    assert hit.meta["table"] == "line_items"


# ─── ranking + cap across the merged sources ─────────────────────────────────

def test_results_are_ranked_across_sources():
    # An exact column match should outrank a substring table match.
    conn = _conn(_sets(
        tables=[{"name": "customer_status", "database": "analytics", "engine": "MergeTree"}],
        columns=[{"name": "status", "database": "analytics", "table": "orders"}],
    ))
    hits = _run(conn.search_objects("status"))
    assert hits[0].name == "status" and hits[0].meta["match"] == MATCH_EXACT


def test_limit_caps_final_result():
    conn = _conn(_sets(tables=[
        {"name": f"orders_{i}", "database": "analytics", "engine": "MergeTree"}
        for i in range(20)
    ]))
    hits = _run(conn.search_objects("orders", limit=5))
    assert len(hits) == 5
