"""``execute`` returns aggregation results as rows, not just hits.

Symptom that motivated these tests: a count / group-by written as
``{"size": 0, "aggs": {"by_status": {"terms": {"field": "status"}}}}``
came back with zero rows, because ``execute`` read only ``hits`` and
dropped the response's ``aggregations``. Callers read ``columns`` /
``rows`` only, so the answer was empty.
"""

from __future__ import annotations

import asyncio
from typing import Any

from datalic_elasticsearch.aggregations import (
    aggregation_rows,
    aggregations_truncated,
    columns_of,
)
from datalic_elasticsearch.connector import ElasticsearchConnector


class _FakeClient:
    def __init__(self, response: dict[str, Any]) -> None:
        self.response = response
        self.calls: list[dict[str, Any]] = []

    async def search(self, index: str, body: dict[str, Any]) -> dict[str, Any]:
        self.calls.append({"index": index, "body": body})
        return self.response


def _connector(response: dict[str, Any]) -> ElasticsearchConnector:
    c = ElasticsearchConnector({"host": "localhost"})
    c._client = _FakeClient(response)
    return c


def _run(coro):
    return asyncio.new_event_loop().run_until_complete(coro)


def _terms_response() -> dict[str, Any]:
    return {
        "hits": {"total": {"value": 30}, "hits": []},
        "aggregations": {
            "by_status": {
                "doc_count_error_upper_bound": 0,
                "sum_other_doc_count": 0,
                "buckets": [
                    {"key": "open", "doc_count": 20, "avg_amount": {"value": 12.5}},
                    {"key": "closed", "doc_count": 10, "avg_amount": {"value": 7.0}},
                ],
            }
        },
    }


def test_size_zero_terms_aggregation_returns_one_row_per_bucket():
    c = _connector(_terms_response())
    resp = _run(c.execute({
        "index": "idx", "size": 0,
        "aggs": {"by_status": {"terms": {"field": "status"},
                               "aggs": {"avg_amount": {"avg": {"field": "amount"}}}}},
    }))
    assert resp.columns == ["by_status", "doc_count", "avg_amount"]
    assert resp.rows == [
        {"by_status": "open", "doc_count": 20, "avg_amount": 12.5},
        {"by_status": "closed", "doc_count": 10, "avg_amount": 7.0},
    ]
    assert resp.row_count == 2
    # size 0 asked for no documents, and every bucket is present.
    assert resp.truncated is False
    assert resp.total_row_count == 30


def test_metric_only_aggregation_is_a_single_row():
    c = _connector({
        "hits": {"total": {"value": 5}, "hits": []},
        "aggregations": {
            "n": {"value": 5},
            "amount_stats": {"count": 5, "min": 1.0, "max": 9.0, "avg": 4.0, "sum": 20.0},
        },
    })
    resp = _run(c.execute({"index": "idx", "size": 0, "aggs": {}}))
    assert resp.rows == [{
        "n": 5, "amount_stats.count": 5, "amount_stats.min": 1.0,
        "amount_stats.max": 9.0, "amount_stats.avg": 4.0, "amount_stats.sum": 20.0,
    }]


def test_hits_are_kept_after_aggregation_rows():
    response = _terms_response()
    response["hits"] = {
        "total": {"value": 30},
        "hits": [{"_id": "1", "_index": "idx", "_score": 1.0, "_source": {"status": "open"}}],
    }
    c = _connector(response)
    resp = _run(c.execute({"index": "idx", "size": 1, "aggs": {}}))
    assert len(resp.rows) == 3
    assert resp.rows[-1] == {"status": "open", "_id": "1", "_index": "idx", "_score": 1.0}
    assert resp.columns == ["by_status", "doc_count", "avg_amount", "status", "_id", "_index", "_score"]
    # One of 30 documents was returned.
    assert resp.truncated is True


def test_search_without_aggregations_is_unchanged():
    c = _connector({
        "hits": {"total": {"value": 1},
                 "hits": [{"_id": "a", "_index": "idx", "_score": 2.0, "_source": {"x": 1}}]},
    })
    resp = _run(c.execute({"index": "idx", "query": {"match_all": {}}}))
    assert resp.columns == ["x", "_id", "_index", "_score"]
    assert resp.rows == [{"x": 1, "_id": "a", "_index": "idx", "_score": 2.0}]
    assert resp.truncated is False


def test_nested_date_histogram_carries_parent_key_and_counts():
    aggs = {
        "per_day": {"buckets": [
            {"key": 1700000000000, "key_as_string": "2023-11-14", "doc_count": 3,
             "by_kind": {"sum_other_doc_count": 0, "buckets": [
                 {"key": "a", "doc_count": 2}, {"key": "b", "doc_count": 1}]}},
        ]},
    }
    assert aggregation_rows(aggs) == [
        {"per_day": "2023-11-14", "per_day.doc_count": 3, "by_kind": "a", "doc_count": 2},
        {"per_day": "2023-11-14", "per_day.doc_count": 3, "by_kind": "b", "doc_count": 1},
    ]


def test_composite_keys_expand_and_after_key_marks_truncation():
    aggs = {"combo": {"after_key": {"k1": "z", "k2": 9}, "buckets": [
        {"key": {"k1": "x", "k2": 1}, "doc_count": 4}]}}
    assert aggregation_rows(aggs) == [{"combo.k1": "x", "combo.k2": 1, "doc_count": 4}]
    assert aggregations_truncated(aggs) is True


def test_terms_with_other_docs_is_truncated():
    aggs = {"t": {"sum_other_doc_count": 7, "buckets": [{"key": "a", "doc_count": 1}]}}
    assert aggregations_truncated(aggs) is True


def test_single_bucket_and_keyed_buckets_and_percentiles():
    aggs = {
        "only_open": {"doc_count": 4, "avg_v": {"value": 2.0}},
        "ranges": {"buckets": {"low": {"doc_count": 1}, "high": {"doc_count": 2}}},
        "pct": {"values": {"50.0": 3.0, "99.0": 8.0}},
    }
    rows = aggregation_rows(aggs)
    assert {"pct.50.0": 3.0, "pct.99.0": 8.0, "only_open.doc_count": 4, "avg_v": 2.0} in rows
    assert {"pct.50.0": 3.0, "pct.99.0": 8.0, "ranges": "low", "doc_count": 1} in rows
    assert {"pct.50.0": 3.0, "pct.99.0": 8.0, "ranges": "high", "doc_count": 2} in rows
    assert columns_of(rows)[:2] == ["pct.50.0", "pct.99.0"]


def test_empty_aggregations_yield_no_rows():
    assert aggregation_rows(None) == []
    assert aggregation_rows({"t": {"buckets": []}}) == []
    assert aggregations_truncated(None) is False


def test_size_zero_without_aggregations_returns_the_hit_total_as_a_row():
    """``{"index": "orders", "size": 0, "track_total_hits": true}`` asks "how many
    match". It came back with zero rows (no hits were requested, no aggregations
    exist), so "How many orders are in the orders index?" had no renderable
    result. The hit total is the answer."""
    c = _connector({"hits": {"total": {"value": 6, "relation": "eq"}, "hits": []}})
    r = _run(c.execute({"index": "orders", "size": 0, "track_total_hits": True}))
    assert r.rows == [{"count": 6}] and r.columns == ["count"] and r.total_row_count == 6


def test_size_zero_with_aggregations_still_returns_the_buckets():
    c = _connector(_terms_response())
    r = _run(c.execute({"index": "orders", "size": 0, "aggs": {"by_status": {"terms": {"field": "status"}}}}))
    assert r.rows and {"count": 30} not in r.rows
