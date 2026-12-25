"""Facet blocks flatten into rows instead of vanishing."""

from __future__ import annotations

from datalic_algolia.facets import columns_of, facet_hit_rows, facet_rows


def test_facets_and_stats_become_rows():
    rows = facet_rows({"facets": {"brand": {"B": 1, "A": 4}},
                       "facets_stats": {"price": {"min": 1, "max": 9, "avg": 5, "sum": 10}}})
    assert rows == [
        {"facet": "brand", "value": "A", "count": 4},
        {"facet": "brand", "value": "B", "count": 1},
        {"facet": "price", "min": 1, "max": 9, "avg": 5, "sum": 10},
    ]
    assert columns_of(rows) == ["facet", "value", "count", "min", "max", "avg", "sum"]


def test_facet_hits():
    assert facet_hit_rows({"facetHits": [{"value": "A", "count": 2}]}, "brand") == [
        {"facet": "brand", "value": "A", "count": 2}]


def test_no_facets():
    assert facet_rows({}) == []
