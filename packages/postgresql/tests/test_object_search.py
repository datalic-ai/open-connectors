"""PostgreSQL SupportsObjectSearch — catalog scan + ranked merge.

Fake asyncpg pool whose fetch() returns a queued result set per call (the five
catalog scans happen in a fixed order: tables, matviews, columns, procs,
sequences). Asserts the scan SQL, the row→DbObject mapping per source, and that
the merged result is ranked + capped.
"""

import asyncio
from contextlib import asynccontextmanager

from datalic_db_core import MATCH_EXACT, SupportsObjectSearch
from datalic_postgresql.connector import PostgreSQLConnector


class _Conn:
    def __init__(self, result_sets):
        self._queue = list(result_sets)
        self.calls = []

    async def fetch(self, sql, *params):
        self.calls.append((sql, params))
        return self._queue.pop(0) if self._queue else []


class _Pool:
    def __init__(self, conn):
        self._conn = conn

    @asynccontextmanager
    async def acquire(self):
        yield self._conn


def _connector(result_sets):
    conn = PostgreSQLConnector.__new__(PostgreSQLConnector)
    conn._schema = "public"
    conn._pool = _Pool(_Conn(result_sets))
    return conn


# Order matches search_objects: tables, matviews, columns, procs, sequences.
def _sets(tables=None, matviews=None, columns=None, procs=None, sequences=None):
    return [tables or [], matviews or [], columns or [], procs or [], sequences or []]


def test_connector_satisfies_protocol():
    assert isinstance(_connector(_sets()), SupportsObjectSearch)


def test_scans_ilike_with_pattern_and_cap():
    conn = _connector(_sets())
    asyncio.run(conn.search_objects("ord", limit=10))
    sql, params = conn._pool._conn.calls[0]
    assert "ILIKE $1" in sql and params == ("%ord%", 200)


def test_table_view_foreign_categories_mapped_from_table_type():
    conn = _connector(_sets(tables=[
        {"name": "orders", "ns": "public", "tt": "BASE TABLE"},
        {"name": "v_orders", "ns": "public", "tt": "VIEW"},
        {"name": "ext_orders", "ns": "public", "tt": "FOREIGN"},
    ]))
    hits = asyncio.run(conn.search_objects("orders"))
    by_name = {h.name: h.category for h in hits}
    assert by_name == {"orders": "tables", "v_orders": "views", "ext_orders": "foreign_tables"}


def test_column_hit_carries_table_in_meta():
    conn = _connector(_sets(columns=[
        {"name": "order_id", "ns": "public", "tbl": "line_items"},
    ]))
    hit = asyncio.run(conn.search_objects("order"))[0]
    assert hit.category == "columns"
    assert hit.meta["table"] == "line_items"


def test_function_vs_procedure_from_prokind():
    conn = _connector(_sets(procs=[
        {"name": "calc_total", "ns": "public", "kind": "f"},
        {"name": "calc_runner", "ns": "public", "kind": "p"},
    ]))
    hits = asyncio.run(conn.search_objects("calc"))
    by_name = {h.name: h.category for h in hits}
    assert by_name == {"calc_total": "functions", "calc_runner": "procedures"}


def test_results_are_ranked_across_sources():
    # An exact column match should outrank a substring table match.
    conn = _connector(_sets(
        tables=[{"name": "customer_status", "ns": "public", "tt": "BASE TABLE"}],
        columns=[{"name": "status", "ns": "public", "tbl": "orders"}],
    ))
    hits = asyncio.run(conn.search_objects("status"))
    assert hits[0].name == "status" and hits[0].meta["match"] == MATCH_EXACT


def test_limit_caps_final_result():
    conn = _connector(_sets(tables=[
        {"name": f"orders_{i}", "ns": "public", "tt": "BASE TABLE"} for i in range(20)
    ]))
    hits = asyncio.run(conn.search_objects("orders", limit=5))
    assert len(hits) == 5
