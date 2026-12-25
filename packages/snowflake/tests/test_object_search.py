"""Snowflake SupportsObjectSearch — INFORMATION_SCHEMA scan + ranked merge.

No live warehouse — a fake cursor returns a queued result set per execute (the
four scans happen in a fixed order: tables, columns, routines, sequences).
Asserts the ILIKE scan SQL/params, the row→DbObject mapping per source, and that
the merged result is ranked + capped. Mirrors test_object_list.py's fake pattern.
"""

import asyncio

from datalic_db_core import MATCH_EXACT, SupportsObjectSearch
from datalic_snowflake.connector import SnowflakeConnector


class _Cursor:
    def __init__(self, result_sets):
        self._queue = list(result_sets)
        self.calls = []
        self._current = []

    def execute(self, sql, *params):
        self.calls.append((sql, params))
        self._current = self._queue.pop(0) if self._queue else []

    def fetchall(self):
        return [tuple(r.values()) for r in self._current]

    @property
    def description(self):
        # Column names come from the SELECT aliases per source; derive them from
        # the keys of the current result set's rows (the fake feeds dict rows).
        if not self._current:
            return None
        return [(k,) for k in self._current[0].keys()]

    def close(self):
        pass


class _Conn:
    def __init__(self, result_sets):
        self._cursor = _Cursor(result_sets)

    def cursor(self):
        return self._cursor


def _connector(result_sets):
    c = SnowflakeConnector.__new__(SnowflakeConnector)
    c._read_only = False
    c._schema = "PUBLIC"
    c._conn = _Conn(result_sets)
    return c


# Order matches search_objects: tables, columns, routines, sequences.
def _sets(tables=None, columns=None, routines=None, sequences=None):
    return [tables or [], columns or [], routines or [], sequences or []]


def test_connector_satisfies_object_search_protocol():
    assert isinstance(_connector(_sets()), SupportsObjectSearch)


def test_scans_ilike_with_pattern_and_cap():
    c = _connector(_sets())
    asyncio.run(c.search_objects("ord", limit=10))
    sql, params = c._conn._cursor.calls[0]
    assert "ILIKE %s" in sql
    assert params == (["%ord%", 200],)


def test_table_and_view_categories_mapped_from_table_type():
    c = _connector(_sets(tables=[
        {"NAME": "ORDERS", "NS": "PUBLIC", "TT": "BASE TABLE"},
        {"NAME": "V_ORDERS", "NS": "PUBLIC", "TT": "VIEW"},
    ]))
    hits = asyncio.run(c.search_objects("orders"))
    by_name = {h.name: h.category for h in hits}
    assert by_name == {"ORDERS": "tables", "V_ORDERS": "views"}


def test_column_hit_carries_table_in_meta():
    c = _connector(_sets(columns=[
        {"NAME": "ORDER_ID", "NS": "PUBLIC", "TBL": "LINE_ITEMS"},
    ]))
    hit = asyncio.run(c.search_objects("order"))[0]
    assert hit.category == "columns"
    assert hit.meta["table"] == "LINE_ITEMS"


def test_function_vs_procedure_from_routine_type():
    c = _connector(_sets(routines=[
        {"NAME": "CALC_TOTAL", "NS": "PUBLIC", "RT": "FUNCTION"},
        {"NAME": "CALC_RUNNER", "NS": "PUBLIC", "RT": "PROCEDURE"},
    ]))
    hits = asyncio.run(c.search_objects("calc"))
    by_name = {h.name: h.category for h in hits}
    assert by_name == {"CALC_TOTAL": "functions", "CALC_RUNNER": "procedures"}


def test_sequence_hit_mapped():
    c = _connector(_sets(sequences=[
        {"NAME": "ORDERS_SEQ", "NS": "PUBLIC"},
    ]))
    hit = asyncio.run(c.search_objects("orders"))[0]
    assert hit.category == "sequences" and hit.native_type == "SEQUENCE"


def test_results_are_ranked_across_sources():
    # An exact column match should outrank a substring table match.
    c = _connector(_sets(
        tables=[{"NAME": "CUSTOMER_STATUS", "NS": "PUBLIC", "TT": "BASE TABLE"}],
        columns=[{"NAME": "STATUS", "NS": "PUBLIC", "TBL": "ORDERS"}],
    ))
    hits = asyncio.run(c.search_objects("status"))
    assert hits[0].name == "STATUS" and hits[0].meta["match"] == MATCH_EXACT


def test_limit_caps_final_result():
    c = _connector(_sets(tables=[
        {"NAME": f"ORDERS_{i}", "NS": "PUBLIC", "TT": "BASE TABLE"} for i in range(20)
    ]))
    hits = asyncio.run(c.search_objects("orders", limit=5))
    assert len(hits) == 5
