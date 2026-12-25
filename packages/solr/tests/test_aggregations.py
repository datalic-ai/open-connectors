"""Solr facet / stats / group responses flatten into rows instead of vanishing."""

from __future__ import annotations

from datalic_solr.aggregations import (
    classic_facet_rows,
    columns_of,
    group_rows,
    json_facet_rows,
    stats_rows,
)


def test_terms_with_stats():
    rows = json_facet_rows({"count": 24, "by_brand": {"buckets": [
        {"val": "Aerowild", "count": 5, "avg_price": 189.0},
        {"val": "Ridgeline", "count": 4, "avg_price": 314.0}]}})
    assert rows == [
        {"by_brand": "Aerowild", "count": 5, "avg_price": 189.0},
        {"by_brand": "Ridgeline", "count": 4, "avg_price": 314.0},
    ]


def test_nested_buckets_carry_ancestor_keys():
    rows = json_facet_rows({"count": 24, "cat": {"buckets": [
        {"val": "tents", "count": 3, "brand": {"buckets": [
            {"val": "Ridgeline", "count": 2, "total": 848.0},
            {"val": "Northpeak", "count": 1, "total": 149.0}]}}]}})
    assert rows == [
        {"cat": "tents", "cat.count": 3, "brand": "Ridgeline", "count": 2, "total": 848.0},
        {"cat": "tents", "cat.count": 3, "brand": "Northpeak", "count": 1, "total": 149.0},
    ]


def test_top_level_stats_only_is_one_row():
    assert json_facet_rows({"count": 24, "total": 4567.0, "n": 6}) == [
        {"count": 24, "total": 4567.0, "n": 6}]


def test_query_facet_and_missing_bucket():
    rows = json_facet_rows({"count": 10, "cheap": {"count": 4, "avg": 50.0},
                            "b": {"buckets": [{"val": "x", "count": 1}],
                                  "missing": {"count": 2}}})
    assert {"cheap.count": 4, "avg": 50.0} in rows
    assert {"b": None, "count": 2} in rows


def test_classic_facets_stats_groups():
    assert classic_facet_rows({"facet_fields": {"brand": ["A", 3, "B", 1]},
                               "facet_queries": {"price:[* TO 100]": 7}}) == [
        {"facet": "brand", "value": "A", "count": 3},
        {"facet": "brand", "value": "B", "count": 1},
        {"facet": "query", "value": "price:[* TO 100]", "count": 7},
    ]
    assert stats_rows({"stats_fields": {"price": {"min": 39.0, "max": 529.0,
                                                  "facets": {}}}}) == [
        {"field": "price", "min": 39.0, "max": 529.0}]
    rows = group_rows({"category": {"matches": 24, "groups": [
        {"groupValue": "tents", "doclist": {"numFound": 3, "docs": [{"id": "p01"}]}}]}})
    assert rows == [{"group.category": "tents", "group_found": 3, "id": "p01"}]
    assert columns_of(rows) == ["group.category", "group_found", "id"]


def test_empty():
    assert json_facet_rows(None) == [] and classic_facet_rows({}) == []
