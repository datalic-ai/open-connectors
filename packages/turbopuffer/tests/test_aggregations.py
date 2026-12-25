"""Aggregates and document rows become table rows."""

from __future__ import annotations

from datalic_turbopuffer.aggregations import aggregate_rows, columns_of, document_rows


def test_grouped_and_ungrouped():
    assert aggregate_rows({"aggregation_groups": [{"category": "tents", "count": 3}]}) == [
        {"category": "tents", "count": 3}]
    assert aggregate_rows({"aggregations": {"count": 24, "total": 4567.0}}) == [
        {"count": 24, "total": 4567.0}]
    assert aggregate_rows({"rows": []}) == []


def test_document_rows_rename_dist():
    rows = document_rows({"rows": [{"id": "p01", "$dist": 0.12, "vector": [0.1]}]},
                         score_kind="distance")
    assert rows == [{"id": "p01", "_score": 0.12, "score_kind": "distance"}]
    assert columns_of(rows) == ["id", "_score", "score_kind"]
    bm25 = document_rows({"rows": [{"id": "a", "$dist": 7.5}]}, score_kind=None)
    assert bm25 == [{"id": "a", "_score": 7.5}]
