"""Elasticsearch enforce_read_only tests."""

from __future__ import annotations

import pytest
from datalic_db_core.read_only import ReadOnlyViolationError

from datalic_elasticsearch import ElasticsearchConnector


def _conn():
    return ElasticsearchConnector({"host": "localhost", "port": 9200})


def Q(method: str, endpoint: str, body: dict | None = None) -> dict:
    return {"method": method, "endpoint": endpoint, "body": body or {}}


class TestDestructiveEndpoints:
    @pytest.mark.parametrize("query", [
        Q("POST", "/myindex/_delete_by_query", {"query": {"match_all": {}}}),
        Q("POST", "/myindex/_update_by_query", {}),
        Q("POST", "/myindex/_update/1", {}),
        Q("PUT", "/myindex/_doc/1", {"x": 1}),
        Q("DELETE", "/myindex/_doc/1"),
        Q("PUT", "/myindex"),    # index DDL
        Q("DELETE", "/myindex"),
        Q("POST", "/myindex/_close"),
        Q("POST", "/myindex/_open"),
        Q("POST", "/myindex/_aliases"),
        Q("PUT", "/_ingest/pipeline/p1"),
        Q("PUT", "/_watcher/watch/w1"),
        Q("PUT", "/_ml/anomaly_detectors/d1"),
        Q("PUT", "/_snapshot/repo"),
        Q("PUT", "/_security/user/alice"),
        Q("PUT", "/_cluster/settings"),
    ])
    def test_blocked(self, query: dict) -> None:
        with pytest.raises(ReadOnlyViolationError):
            _conn().enforce_read_only(query)


class TestPainlessScript:
    def test_painless_ctx_write_blocked(self) -> None:
        query = Q("POST", "/_search", {
            "script": {
                "source": "ctx._source.counter = ctx._source.counter + 1"
            }
        })
        with pytest.raises(ReadOnlyViolationError):
            _conn().enforce_read_only(query)


class TestAllowed:
    @pytest.mark.parametrize("query", [
        Q("GET", "/myindex/_search", {"query": {"match_all": {}}}),
        Q("POST", "/myindex/_search", {"query": {"match_all": {}}}),
        Q("GET", "/myindex/_count"),
        Q("GET", "/_cat/indices"),
        Q("GET", "/_cluster/health"),
    ])
    def test_allowed(self, query: dict) -> None:
        _conn().enforce_read_only(query)


# ---------------------------------------------------------------------------
# The connector's own access-control seam walks the whole body.
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "body",
    [
        {"script": {"source": "ctx._source.a = 1"}},
        {"query": {"bool": {"filter": [{"script": {"script": {"source": "ctx._source.x = 0"}}}]}}},
        {"aggs": {"m": {"scripted_metric": {"map_script": "ctx._source.n = 1"}}}},
        {"script_fields": {"f": {"script": {"source": "ctx.op = 'delete'"}}}},
    ],
)
def test_connector_enforce_read_only_finds_nested_painless_writes(body):
    """The connector's ``enforce_read_only`` used to look only at a
    top-level ``body.script``; a mutating script one level down (a script
    query, a scripted_metric aggregation, script_fields) passed."""
    from datalic_elasticsearch.connector import ElasticsearchConnector

    c = ElasticsearchConnector.__new__(ElasticsearchConnector)
    with pytest.raises(ReadOnlyViolationError):
        c.enforce_read_only({"method": "POST", "endpoint": "/orders/_search", "body": body})


def test_connector_enforce_read_only_allows_read_scripts():
    from datalic_elasticsearch.connector import ElasticsearchConnector

    c = ElasticsearchConnector.__new__(ElasticsearchConnector)
    c.enforce_read_only({
        "method": "POST", "endpoint": "/orders/_search",
        "body": {"script_fields": {"d": {"script": {"source": "doc['a'].value * 2"}}}},
    })
