"""Tests for object search — the protocol gate and the shared ranker."""

import pytest

from datalic_db_core import (
    DbObject,
    MATCH_EXACT,
    MATCH_PREFIX,
    MATCH_SUBSTRING,
    SupportsObjectSearch,
    rank_object_matches,
)


class _MockSearcher:
    async def search_objects(self, query, limit=50):
        return rank_object_matches(query, [
            DbObject("order_items", "tables"),
            DbObject("orders", "tables"),
        ])[:limit]


class _NotASearcher:
    async def list_tables(self, schema=None):
        return []


def test_isinstance_gate_recognizes_implementer():
    assert isinstance(_MockSearcher(), SupportsObjectSearch)


def test_isinstance_gate_excludes_non_implementer():
    assert not isinstance(_NotASearcher(), SupportsObjectSearch)


def test_rank_orders_exact_before_prefix_before_substring():
    objs = [
        DbObject("customer_order", "tables"),  # substring (contains "order")
        DbObject("order", "tables"),           # exact
        DbObject("orders", "tables"),          # prefix (starts with "order")
    ]
    ranked = rank_object_matches("order", objs)
    assert [o.name for o in ranked] == ["order", "orders", "customer_order"]
    assert ranked[0].meta["match"] == MATCH_EXACT
    assert ranked[1].meta["match"] == MATCH_PREFIX
    assert ranked[2].meta["match"] == MATCH_SUBSTRING


def test_rank_is_case_insensitive():
    ranked = rank_object_matches("ORD", [DbObject("Orders", "tables")])
    assert ranked[0].meta["match"] == MATCH_PREFIX


def test_rank_ties_break_on_name():
    ranked = rank_object_matches("x", [DbObject("xb", "tables"), DbObject("xa", "tables")])
    assert [o.name for o in ranked] == ["xa", "xb"]


@pytest.mark.asyncio
async def test_searcher_returns_ranked_hits():
    hits = await _MockSearcher().search_objects("orders")
    assert hits[0].name == "orders"  # exact ranks first
