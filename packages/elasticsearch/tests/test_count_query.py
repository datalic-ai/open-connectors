"""Stub-based tests for count_query (SupportsQueryCount).

count_query accepts the same Query DSL shape as execute() — a dict (or
JSON string) with a top-level "index" key — and calls the ES _count API
on the matching index + query body, returning the exact integer total.

The _count API ignores any size/from in the body, so count_query always
returns the full number of matching documents regardless of whether the
caller's query carried a page-size limit.
"""
from __future__ import annotations

import asyncio
import json

import pytest

from datalic_elasticsearch.connector import (
    ElasticsearchConnector,
)


# ---------------------------------------------------------------------------
# Stub client — records what was passed to .count() and returns a canned total
# ---------------------------------------------------------------------------


class _FakeCountClient:
    """Captures every .count() call; returns {"count": <count>}."""

    def __init__(self, count: int = 42):
        self._count = count
        self.calls: list[dict] = []

    async def count(self, *, index=None, query=None, **kwargs):
        self.calls.append({"index": index, "query": query})
        return {"count": self._count}


def _conn(count: int = 42) -> ElasticsearchConnector:
    """Build a connector that never touches the network."""
    c = ElasticsearchConnector.__new__(ElasticsearchConnector)
    c._client = _FakeCountClient(count=count)
    return c


def _run(coro):
    return asyncio.new_event_loop().run_until_complete(coro)


# ---------------------------------------------------------------------------
# Happy-path: correct return value and correct _count call args
# ---------------------------------------------------------------------------


def test_count_query_returns_exact_integer():
    """count_query returns the integer from _count, not a float or string."""
    c = _conn(count=42)
    result = _run(c.count_query({"index": "orders", "query": {"match_all": {}}}))
    assert result == 42
    assert type(result) is int


def test_count_query_passes_correct_index():
    """The index extracted from the query dict is forwarded to _count."""
    c = _conn(count=7)
    _run(c.count_query({"index": "products", "query": {"match_all": {}}}))
    assert c._client.calls[0]["index"] == "products"


def test_count_query_passes_query_body():
    """The 'query' sub-dict is forwarded as the query= arg to _count."""
    q_body = {"term": {"status": "active"}}
    c = _conn(count=3)
    _run(c.count_query({"index": "orders", "query": q_body}))
    assert c._client.calls[0]["query"] == q_body


def test_count_query_accepts_json_string():
    """A JSON-encoded string is accepted, matching execute()'s string path."""
    payload = json.dumps({"index": "events", "query": {"match_all": {}}})
    c = _conn(count=100)
    result = _run(c.count_query(payload))
    assert result == 100
    assert c._client.calls[0]["index"] == "events"


def test_count_query_uses_alternate_index_key():
    """'_index' is accepted as an alias for 'index', same as execute()."""
    c = _conn(count=5)
    _run(c.count_query({"_index": "logs", "query": {"match_all": {}}}))
    assert c._client.calls[0]["index"] == "logs"


def test_count_query_zero_matches():
    """A query that matches nothing returns 0 cleanly."""
    c = _conn(count=0)
    result = _run(c.count_query({"index": "orders", "query": {"term": {"status": "gone"}}}))
    assert result == 0


def test_count_query_large_count():
    """Large counts are returned as plain int without truncation."""
    c = _conn(count=10_000_000)
    result = _run(c.count_query({"index": "events", "query": {"match_all": {}}}))
    assert result == 10_000_000


# ---------------------------------------------------------------------------
# size / from in the body are ignored by _count (correct semantics)
# ---------------------------------------------------------------------------


def test_count_query_ignores_size_in_input():
    """When the query body carries a size limit, _count is still called
    (ignoring the size field), so the returned total is the full match count,
    not the page size.  This is the correct 'X of N' semantics."""
    c = _conn(count=999)
    result = _run(
        c.count_query({"index": "orders", "query": {"match_all": {}}, "size": 50})
    )
    assert result == 999


# ---------------------------------------------------------------------------
# Input-validation errors mirror execute()'s checks
# ---------------------------------------------------------------------------


def test_count_query_rejects_missing_index():
    """A dict without an 'index' key raises ValueError with the required-shape message."""
    c = _conn()
    with pytest.raises(ValueError, match="must specify an index"):
        _run(c.count_query({"query": {"match_all": {}}}))


def test_count_query_rejects_empty_index():
    """Whitespace-only index strings fail the same way execute() does."""
    c = _conn()
    with pytest.raises(ValueError, match="must specify an index"):
        _run(c.count_query({"index": "   ", "query": {"match_all": {}}}))


def test_count_query_rejects_wildcard_index():
    """'*' is rejected — count_query must target a concrete index."""
    c = _conn()
    with pytest.raises(ValueError, match="wildcard"):
        _run(c.count_query({"index": "*", "query": {"match_all": {}}}))


def test_count_query_rejects_all_index():
    """'_all' is rejected — same rule as execute()."""
    c = _conn()
    with pytest.raises(ValueError, match="wildcard"):
        _run(c.count_query({"index": "_all", "query": {"match_all": {}}}))


def test_count_query_rejects_system_index():
    """System indices (dot-prefixed) are blocked."""
    c = _conn()
    with pytest.raises(ValueError, match="system"):
        _run(c.count_query({"index": ".kibana", "query": {"match_all": {}}}))


def test_count_query_rejects_non_dict_input():
    """A non-dict, non-string value raises the same ValueError as execute()."""
    c = _conn()
    with pytest.raises(ValueError, match="Query DSL"):
        _run(c.count_query([{"match_all": {}}]))
