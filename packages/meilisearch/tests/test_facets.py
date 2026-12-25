"""Facet blocks flatten into rows instead of vanishing."""

from __future__ import annotations

from datalic_meilisearch.facets import columns_of, facet_rows, facet_search_rows


def test_distribution_and_stats_become_rows():
    rows = facet_rows({
        "facetDistribution": {"brand": {"B": 2, "A": 5, "C": 2}},
        "facetStats": {"price": {"min": 39.0, "max": 529.0}},
    })
    assert rows == [
        {"facet": "brand", "value": "A", "count": 5},
        {"facet": "brand", "value": "B", "count": 2},
        {"facet": "brand", "value": "C", "count": 2},
        {"facet": "price", "min": 39.0, "max": 529.0},
    ]
    assert columns_of(rows) == ["facet", "value", "count", "min", "max"]


def test_no_facets_no_rows():
    assert facet_rows({"hits": []}) == []


def test_facet_search_rows():
    assert facet_search_rows({"facetHits": [{"value": "Ridgeline", "count": 4}]}, "brand") == [
        {"facet": "brand", "value": "Ridgeline", "count": 4}
    ]
