"""count_query uses the OpenSearch _count API to return the exact hit total.

The result-footer "X of N" total shown in the Console depends on this method
returning the full match count for the query, ignoring any size/from paging
the caller may have included. Tests use a stub client — no live cluster needed.
"""
from __future__ import annotations

import asyncio
import json

import pytest

from datalic_opensearch.connector import OpenSearchConnector


# ---------------------------------------------------------------------------
# Stub client
# ---------------------------------------------------------------------------

class _FakeCountClient:
    """Records the arguments passed to .count() and returns a fixed count."""

    def __init__(self, count: int = 42) -> None:
        self._count = count
        self.calls: list[dict] = []

    async def count(self, index, body=None):
        self.calls.append({"index": index, "body": body})
        return {"count": self._count}


def _conn(count: int = 42) -> OpenSearchConnector:
    """Build a connector instance without a live client."""
    c = OpenSearchConnector.__new__(OpenSearchConnector)
    c._client = _FakeCountClient(count)
    return c


def _run(coro):
    return asyncio.new_event_loop().run_until_complete(coro)


# ---------------------------------------------------------------------------
# Happy path
# ---------------------------------------------------------------------------

class TestCountQueryReturnsCount:
    def test_returns_integer_count(self):
        """count_query returns the integer value from the _count response."""
        c = _conn(42)
        result = _run(c.count_query({"index": "orders", "query": {"match_all": {}}}))
        assert result == 42

    def test_passes_index_to_client(self):
        """The index key is forwarded to the _count API call."""
        c = _conn(7)
        _run(c.count_query({"index": "events", "query": {"term": {"status": "open"}}}))
        assert c._client.calls[0]["index"] == "events"

    def test_passes_query_body_to_client(self):
        """The query sub-key is wrapped in {"query": ...} for the _count body."""
        c = _conn(3)
        _run(c.count_query({"index": "logs", "query": {"term": {"level": "error"}}}))
        body = c._client.calls[0]["body"]
        assert body == {"query": {"term": {"level": "error"}}}

    def test_omitted_query_sends_empty_body(self):
        """A query dict with no 'query' sub-key sends an empty body to _count,
        which matches all documents — consistent with execute() behaviour on a
        bare search with no filter.
        """
        c = _conn(100)
        _run(c.count_query({"index": "orders"}))
        body = c._client.calls[0]["body"]
        assert body == {}

    def test_accepts_json_string_input(self):
        """A JSON string is accepted as query input, mirroring execute()."""
        c = _conn(5)
        payload = json.dumps({"index": "items", "query": {"match_all": {}}})
        result = _run(c.count_query(payload))
        assert result == 5

    def test_size_field_is_stripped_from_body(self):
        """The 'size' pagination key is not forwarded to _count because _count
        always returns the full match total regardless of page size.
        """
        c = _conn(99)
        _run(c.count_query({"index": "orders", "size": 50, "query": {"match_all": {}}}))
        body = c._client.calls[0]["body"]
        assert "size" not in body

    def test_does_not_mutate_caller_dict(self):
        """count_query must not pop keys from the caller's original dict."""
        original = {"index": "orders", "query": {"match_all": {}}}
        copy = dict(original)
        _run(_conn().count_query(original))
        assert original == copy

    def test_zero_count_returned_as_int(self):
        """A zero count from the cluster is returned as the integer 0."""
        c = _conn(0)
        result = _run(c.count_query({"index": "empty_index", "query": {"match_all": {}}}))
        assert result == 0
        assert isinstance(result, int)

    def test_large_count_returned_correctly(self):
        """Very large hit counts (> 10 000) are returned unchanged."""
        c = _conn(10_000_000)
        result = _run(c.count_query({"index": "huge", "query": {"match_all": {}}}))
        assert result == 10_000_000

    def test_index_alias_forwarded(self):
        """Comma-separated index list (multi-index alias) is forwarded as-is."""
        c = _conn(11)
        _run(c.count_query({"index": "orders,returns", "query": {"match_all": {}}}))
        assert c._client.calls[0]["index"] == "orders,returns"

    def test_underscore_index_key_accepted(self):
        """The '_index' key is accepted as an alias for 'index', same as execute()."""
        c = _conn(8)
        result = _run(c.count_query({"_index": "logs", "query": {"term": {"ok": True}}}))
        assert result == 8
        assert c._client.calls[0]["index"] == "logs"


# ---------------------------------------------------------------------------
# Input validation — mirrors execute() rejection rules
# ---------------------------------------------------------------------------

class TestCountQueryValidation:
    def test_non_dict_non_string_raises(self):
        """A list input is not a valid query shape and must raise ValueError."""
        with pytest.raises(ValueError, match="OpenSearch requires Query DSL"):
            _run(_conn().count_query([{"match_all": {}}]))

    def test_missing_index_raises(self):
        """A query dict without an 'index' key raises with a descriptive message."""
        with pytest.raises(ValueError, match="must specify an index"):
            _run(_conn().count_query({"query": {"match_all": {}}}))

    def test_empty_index_string_raises(self):
        """An empty-string index key raises the same as a missing index."""
        with pytest.raises(ValueError, match="must specify an index"):
            _run(_conn().count_query({"index": "", "query": {"match_all": {}}}))

    def test_system_index_blocked(self):
        """Index names starting with '.' (system indices) are rejected."""
        with pytest.raises(ValueError, match="system indices blocked"):
            _run(_conn().count_query({"index": ".security", "query": {"match_all": {}}}))

    def test_wildcard_star_blocked(self):
        """Cross-index wildcard '*' is rejected to prevent unscoped cluster scans."""
        with pytest.raises(ValueError, match="wildcard"):
            _run(_conn().count_query({"index": "*", "query": {"match_all": {}}}))

    def test_wildcard_all_blocked(self):
        """Cross-index wildcard '_all' is rejected for the same reason as '*'."""
        with pytest.raises(ValueError, match="wildcard"):
            _run(_conn().count_query({"index": "_all", "query": {"match_all": {}}}))

    def test_invalid_json_string_raises(self):
        """A malformed JSON string raises a json.JSONDecodeError before any network call."""
        import json
        with pytest.raises(json.JSONDecodeError):
            _run(_conn().count_query("{not valid json}"))
