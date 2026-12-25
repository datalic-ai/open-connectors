"""ClickHouse object catalog (`SupportsObjectList`) — per-dialect taxonomy.

Pins ClickHouse's own object-browser taxonomy and the system-table SQL that
produces it. ClickHouse does not reuse a generic schema/table/view/sequence
base: databases are the namespace layer, tables carry an engine, materialized
views are tables with the ``MaterializedView`` engine, and dictionaries are a
first-class object type. The cross-dialect engine must not compose this SQL —
it queries ClickHouse's ``system`` tables, so it's pinned here.
"""

from __future__ import annotations

import asyncio

import pytest

from datalic_db_core.objects import SupportsObjectList
from datalic_clickhouse import ClickHouseConnector


def _run(coro):
    return asyncio.run(coro)


class _RecordingConnector(ClickHouseConnector):
    """Records the catalog SQL and returns canned rows keyed by a matcher."""

    def __init__(self, db: str, responses: list[tuple[str, list[dict]]]):
        super().__init__({"database": db})
        self._responses = responses
        self.sql: list[str] = []

    async def _execute_stats_query(self, query, params=None):  # type: ignore[override]
        self.sql.append(query)
        for needle, rows in self._responses:
            if needle in query:
                return rows
        return []


def _conn(responses=None) -> _RecordingConnector:
    return _RecordingConnector("analytics", responses or [])


# ─── protocol compliance ─────────────────────────────────────────────────────

def test_is_supports_object_list():
    assert isinstance(_conn(), SupportsObjectList)


def test_category_keys_and_order():
    cats = _run(_conn().list_object_categories())
    assert [c.key for c in cats] == [
        "databases", "tables", "matviews", "dictionaries", "functions"
    ]


def test_category_native_terms():
    cats = {c.key: c for c in _run(_conn().list_object_categories())}
    assert cats["databases"].native_term == "DATABASE"
    assert cats["tables"].native_term == "TABLE"
    assert cats["matviews"].native_term == "MATERIALIZED VIEW"
    assert cats["dictionaries"].native_term == "DICTIONARY"
    assert cats["functions"].native_term == "FUNCTION"
    # has_children only for the expandable categories.
    assert cats["databases"].has_children is True
    assert cats["tables"].has_children is True
    assert cats["matviews"].has_children is True
    assert cats["dictionaries"].has_children is False
    assert cats["functions"].has_children is False


# ─── unknown category raises ──────────────────────────────────────────

def test_unknown_category_raises():
    with pytest.raises(ValueError, match="unknown object category: bogus"):
        _run(_conn().list_objects("bogus"))


# ─── databases: skips ClickHouse system DBs ──────────────────────────────────

def test_databases_skips_system():
    conn = _conn([("system.databases", [
        {"name": "analytics"}, {"name": "system"},
        {"name": "information_schema"}, {"name": "staging"},
    ])])
    objs = _run(conn.list_objects("databases"))
    assert [o.name for o in objs] == ["analytics", "staging"]
    assert all(o.category == "databases" for o in objs)


# ─── tables: scoped to db, engine surfaced in meta ───────────────────────────

def test_tables_scoped_and_surfaces_engine():
    conn = _conn([("system.tables", [
        {"name": "orders", "engine": "MergeTree"},
        {"name": "events", "engine": "ReplacingMergeTree"},
    ])])
    objs = _run(conn.list_objects("tables"))
    assert conn.sql[0] == (
        "SELECT name, engine FROM system.tables "
        "WHERE database = 'analytics' AND engine NOT LIKE '%View' ORDER BY name"
    )
    assert [o.name for o in objs] == ["orders", "events"]
    assert objs[0].namespace == "analytics"
    assert objs[0].native_type == "MergeTree"
    assert objs[0].meta == {"engine": "MergeTree"}


def test_tables_honors_namespace_override():
    conn = _conn([("system.tables", [])])
    _run(conn.list_objects("tables", namespace="staging"))
    assert "WHERE database = 'staging'" in conn.sql[0]


# ─── matviews: filters engine = MaterializedView ─────────────────────────────

def test_matviews_filters_materialized_view_engine():
    conn = _conn([("system.tables", [
        {"name": "daily_rollup", "engine": "MaterializedView"},
    ])])
    objs = _run(conn.list_objects("matviews"))
    assert "engine = 'MaterializedView'" in conn.sql[0]
    assert objs[0].native_type == "MATERIALIZED VIEW"
    assert objs[0].namespace == "analytics"


# ─── dictionaries: hits system.dictionaries ──────────────────────────────────

def test_dictionaries_hits_system_dictionaries():
    conn = _conn([("system.dictionaries", [{"name": "geo_lookup"}])])
    objs = _run(conn.list_objects("dictionaries"))
    assert "system.dictionaries" in conn.sql[0]
    assert "WHERE database = 'analytics'" in conn.sql[0]
    assert objs[0].name == "geo_lookup"
    assert objs[0].native_type == "DICTIONARY"


# ─── functions: server-global, user-defined ──────────────────────────────────

def test_functions_lists_user_defined():
    conn = _conn([("system.functions", [{"name": "my_udf"}])])
    objs = _run(conn.list_objects("functions"))
    assert "system.functions" in conn.sql[0]
    assert "origin != 'System'" in conn.sql[0]
    assert objs[0].name == "my_udf"
    assert objs[0].native_type == "FUNCTION"
    assert objs[0].namespace is None
