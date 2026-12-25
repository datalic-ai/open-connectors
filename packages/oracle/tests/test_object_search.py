"""Oracle SupportsObjectSearch — ALL_OBJECTS + ALL_TAB_COLUMNS scan + ranked merge.

No live database — a fake ``_execute_stats_query`` returns a queued result set
per call (the two scans happen in a fixed order: objects, then columns) and
records the composed SQL + bind params. Asserts the case-insensitive LIKE scan,
the object_type→category mapping, the column hit's table meta, and that the
merged result is ranked + capped.
"""

import asyncio

from datalic_db_core import MATCH_EXACT, SupportsObjectSearch
from datalic_oracle.connector import OracleConnector


def _connector(*, schema="APP", objects=None, columns=None):
    c = OracleConnector.__new__(OracleConnector)
    c.config = {}
    c._schema = schema
    c._pool = object()  # truthy so _run_search doesn't try to connect()
    c.calls = []
    # Order matches search_objects: objects scan first, then columns scan.
    queue = [objects or [], columns or []]

    async def fake_exec(query, params=None):
        c.calls.append((query, params))
        return queue.pop(0) if queue else []

    c._execute_stats_query = fake_exec  # type: ignore[assignment]
    return c


def test_connector_satisfies_protocol():
    assert isinstance(_connector(), SupportsObjectSearch)


def test_scans_upper_like_with_owner_and_pattern():
    c = _connector()
    asyncio.run(c.search_objects("ord", limit=10))
    obj_query, obj_params = c.calls[0]
    assert "all_objects" in obj_query
    assert "UPPER(object_name) LIKE UPPER(:pattern)" in obj_query
    assert obj_params == {"owner": "APP", "pattern": "%ord%"}
    col_query, col_params = c.calls[1]
    assert "all_tab_columns" in col_query
    assert col_params == {"owner": "APP", "pattern": "%ord%"}


def test_object_type_mapped_to_category():
    c = _connector(objects=[
        {"NAME": "ORDERS", "OBJ_TYPE": "TABLE"},
        {"NAME": "V_ACTIVE", "OBJ_TYPE": "VIEW"},
        {"NAME": "MV_SALES", "OBJ_TYPE": "MATERIALIZED VIEW"},
        {"NAME": "PKG_BILLING", "OBJ_TYPE": "PACKAGE"},
        {"NAME": "ORDER_SEQ", "OBJ_TYPE": "SEQUENCE"},
    ])
    hits = asyncio.run(c.search_objects("o"))
    by_name = {h.name: h.category for h in hits}
    assert by_name == {
        "ORDERS": "tables",
        "V_ACTIVE": "views",
        "MV_SALES": "matviews",
        "PKG_BILLING": "packages",
        "ORDER_SEQ": "sequences",
    }


def test_unexpected_object_type_is_skipped():
    c = _connector(objects=[
        {"NAME": "ORDERS", "OBJ_TYPE": "TABLE"},
        {"NAME": "WEIRD", "OBJ_TYPE": "LOB"},
    ])
    hits = asyncio.run(c.search_objects("o"))
    assert {h.name for h in hits} == {"ORDERS"}


def test_column_hit_carries_table_in_meta():
    c = _connector(columns=[
        {"NAME": "ORDER_ID", "TBL": "LINE_ITEMS"},
    ])
    hit = asyncio.run(c.search_objects("order"))[0]
    assert hit.category == "columns"
    assert hit.native_type == "COLUMN"
    assert hit.meta["table"] == "LINE_ITEMS"


def test_results_are_ranked_across_sources():
    # An exact column match should outrank a substring table match.
    c = _connector(
        objects=[{"NAME": "CUSTOMER_STATUS", "OBJ_TYPE": "TABLE"}],
        columns=[{"NAME": "STATUS", "TBL": "ORDERS"}],
    )
    hits = asyncio.run(c.search_objects("status"))
    assert hits[0].name == "STATUS" and hits[0].meta["match"] == MATCH_EXACT


def test_limit_caps_final_result():
    c = _connector(objects=[
        {"NAME": f"ORDERS_{i}", "OBJ_TYPE": "TABLE"} for i in range(20)
    ])
    hits = asyncio.run(c.search_objects("orders", limit=5))
    assert len(hits) == 5


def test_namespace_is_connection_owner():
    c = _connector(schema="reporting", objects=[
        {"NAME": "ORDERS", "OBJ_TYPE": "TABLE"},
    ])
    hits = asyncio.run(c.search_objects("orders"))
    assert hits[0].namespace == "REPORTING"
