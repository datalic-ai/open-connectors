"""OS-1 — OpenSearch enforce_read_only tests."""

from __future__ import annotations

import pytest
from datalic_db_core.read_only import ReadOnlyViolationError

from datalic_opensearch import OpenSearchConnector


def _conn():
    return OpenSearchConnector({"host": "localhost", "port": 9200})


def Q(method: str, endpoint: str, body: dict | None = None) -> dict:
    return {"method": method, "endpoint": endpoint, "body": body or {}}


class TestDestructiveEndpoints:
    @pytest.mark.parametrize("query", [
        Q("POST", "/myindex/_delete_by_query"),
        Q("POST", "/myindex/_update_by_query"),
        Q("POST", "/myindex/_update/1"),
        Q("PUT", "/myindex/_doc/1", {"x": 1}),
        Q("DELETE", "/myindex/_doc/1"),
        Q("PUT", "/myindex"),
        Q("DELETE", "/myindex"),
        Q("POST", "/myindex/_close"),
        Q("POST", "/myindex/_aliases"),
        Q("PUT", "/_ingest/pipeline/p"),
        Q("PUT", "/_snapshot/repo"),
        Q("PUT", "/_security/role/r"),
        Q("PUT", "/_cluster/settings"),
    ])
    def test_blocked(self, query: dict) -> None:
        with pytest.raises(ReadOnlyViolationError):
            _conn().enforce_read_only(query)


class TestPluginAdmin:
    @pytest.mark.parametrize("query", [
        Q("PUT", "/_plugins/_security/api/roles/r"),
        Q("POST", "/_plugins/_alerting/monitors"),
        Q("POST", "/_plugins/_anomaly_detection/detectors"),
        Q("PUT", "/_plugins/_ml/models/m"),
        Q("PUT", "/_plugins/_ism/policies/p"),
    ])
    def test_blocked(self, query: dict) -> None:
        """OS-1: OpenSearch-specific plugin admin always blocked on read_only."""
        with pytest.raises(ReadOnlyViolationError):
            _conn().enforce_read_only(query)


class TestPainless:
    def test_painless_write_blocked(self) -> None:
        q = Q("POST", "/_search", {"script": {"source": "ctx._source.x = 1"}})
        with pytest.raises(ReadOnlyViolationError):
            _conn().enforce_read_only(q)


class TestAllowed:
    @pytest.mark.parametrize("query", [
        Q("GET", "/myindex/_search"),
        Q("POST", "/myindex/_search", {"query": {"match_all": {}}}),
        Q("GET", "/myindex/_count"),
        Q("GET", "/_cat/indices"),
    ])
    def test_allowed(self, query: dict) -> None:
        _conn().enforce_read_only(query)
