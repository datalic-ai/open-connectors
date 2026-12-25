"""Facets and groups flatten into rows instead of vanishing."""

from __future__ import annotations

from datalic_typesense.facets import columns_of, facet_rows, group_rows


def test_facet_counts_and_stats_become_rows():
    rows = facet_rows({"facet_counts": [
        {"field_name": "brand", "counts": [{"value": "A", "count": 3}], "stats": {"total_values": 1}},
        {"field_name": "price", "counts": [{"value": "10", "count": 1}],
         "stats": {"min": 10, "max": 10, "avg": 10, "sum": 10, "total_values": 1}},
    ]})
    assert rows == [
        {"facet": "brand", "value": "A", "count": 3},
        {"facet": "price", "value": "10", "count": 1},
        {"facet": "price", "min": 10, "max": 10, "avg": 10, "sum": 10, "total_values": 1},
    ]
    assert columns_of(rows)[:3] == ["facet", "value", "count"]


def test_groups_become_rows_with_keys():
    rows = group_rows({"grouped_hits": [
        {"group_key": ["tents"], "found": 3, "hits": [{"document": {"id": "p01"}}]},
        {"group_key": ["packs"], "found": 3, "hits": [{"document": {"id": "p13"}}]},
    ]}, "category", lambda h: dict(h["document"]))
    assert rows == [
        {"group.category": "tents", "group_found": 3, "id": "p01"},
        {"group.category": "packs", "group_found": 3, "id": "p13"},
    ]


def test_no_facets_no_rows():
    assert facet_rows({"hits": []}) == []
