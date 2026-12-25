"""Elasticsearch SupportsObjectSearch — name scan over indices/aliases/templates.

Elasticsearch objects are identified by name with no SQL catalog, so search is
a case-insensitive substring match over index, alias, and index-template names
from the cat/get APIs, then ranked by the shared ``rank_object_matches``. A
fake ES client returns canned name listings. Asserts protocol satisfaction, the
row→DbObject mapping per source, system-object skipping, ranking across
sources, and that the per-source cap and the final limit both bound the result.
"""
from __future__ import annotations

import asyncio

from datalic_db_core import MATCH_EXACT, SupportsObjectSearch
from datalic_elasticsearch.connector import ElasticsearchConnector


def _run(coro):
    return asyncio.new_event_loop().run_until_complete(coro)


class _FakeIndices:
    def __init__(self, index_names=None, alias_map=None, templates=None):
        self._index_names = index_names or []
        self._alias_map = alias_map or {}
        self._templates = templates or []

    async def get(self, index):
        return {name: {} for name in self._index_names}

    async def get_alias(self, index):
        return self._alias_map

    async def get_index_template(self):
        return {"index_templates": [{"name": n} for n in self._templates]}


class _FakeES:
    def __init__(self, **kwargs):
        self.indices = _FakeIndices(**kwargs)


def _conn(**kwargs):
    c = ElasticsearchConnector.__new__(ElasticsearchConnector)
    c._client = _FakeES(**kwargs)
    return c


def test_connector_satisfies_protocol():
    assert isinstance(_conn(), SupportsObjectSearch)


def test_substring_match_is_case_insensitive_across_sources():
    conn = _conn(
        index_names=["Orders", "customers"],
        alias_map={"Orders": {"aliases": {"orders_read": {}}}},
        templates=["orders_template", "metrics_template"],
    )
    hits = _run(conn.search_objects("order"))
    by_cat = {(h.name, h.category) for h in hits}
    assert ("Orders", "indices") in by_cat
    assert ("orders_read", "aliases") in by_cat
    assert ("orders_template", "index_templates") in by_cat
    # Non-matching names from each source are excluded.
    assert all(h.name not in ("customers", "metrics_template") for h in hits)


def test_native_types_per_source():
    conn = _conn(
        index_names=["orders"],
        alias_map={"orders": {"aliases": {"orders_read": {}}}},
        templates=["orders_template"],
    )
    hits = _run(conn.search_objects("order"))
    native = {h.name: h.native_type for h in hits}
    assert native["orders"] == "INDEX"
    assert native["orders_read"] == "ALIAS"
    assert native["orders_template"] == "INDEX TEMPLATE"


def test_system_objects_are_skipped():
    conn = _conn(
        index_names=["orders", ".kibana"],
        alias_map={"orders": {"aliases": {"orders_read": {}, ".system_alias": {}}}},
        templates=["orders_template", ".system_template"],
    )
    hits = _run(conn.search_objects("o"))
    names = {h.name for h in hits}
    assert ".kibana" not in names
    assert ".system_alias" not in names
    assert ".system_template" not in names


def test_results_are_ranked_exact_first():
    # An exact index-name match outranks a substring template match.
    conn = _conn(
        index_names=["orders"],
        templates=["my_orders_template"],
    )
    hits = _run(conn.search_objects("orders"))
    assert hits[0].name == "orders"
    assert hits[0].meta["match"] == MATCH_EXACT


def test_limit_caps_final_result():
    conn = _conn(index_names=[f"orders_{i}" for i in range(20)])
    hits = _run(conn.search_objects("orders", limit=5))
    assert len(hits) == 5


def test_per_source_cap_bounds_one_source():
    # More indices than the per-source scan cap: search still returns, capped
    # before ranking so one source can't crowd out the response.
    from datalic_elasticsearch.objects import _SEARCH_SCAN_CAP

    conn = _conn(index_names=[f"orders_{i:04d}" for i in range(_SEARCH_SCAN_CAP + 50)])
    hits = _run(conn.search_objects("orders", limit=10_000))
    assert len(hits) == _SEARCH_SCAN_CAP
