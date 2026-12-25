"""Regression: bare Query DSL dicts must not silently fall back to
``index="*"`` (cross-index wildcard search).

Same bug shape as the Mongo collection-required fix (2026-05-07):
when the agent omits the target name from a query object, the
connector previously picked a default that produced wrong-but-
plausible results. For Mongo it was ``names[0]``; for ES it was
``"*"`` (all indices).

This test pins the rejection so a future refactor can't re-introduce
the silent fallback.
"""

from __future__ import annotations

import asyncio
import json

import pytest

from datalic_elasticsearch.connector import (
    ElasticsearchConnector,
    _ES_INDEX_REQUIRED_MSG,
)


def _run(coro):
    return asyncio.new_event_loop().run_until_complete(coro)


@pytest.fixture
def connector() -> ElasticsearchConnector:
    """Connector with no live client — rejection fires before any
    network round-trip."""
    return ElasticsearchConnector({"host": "localhost"})


# ---------------------------------------------------------------------
# Missing index → reject
# ---------------------------------------------------------------------


def test_query_without_index_is_rejected(connector: ElasticsearchConnector):
    """A Query DSL dict without ``index`` (the agent's most likely
    mistake) is rejected with the required-shape message."""
    with pytest.raises(ValueError, match="must specify an index"):
        _run(connector.execute({"query": {"match_all": {}}}))


def test_explicit_wildcard_index_is_rejected(connector: ElasticsearchConnector):
    """Even if the agent explicitly passes ``"*"``, reject — the agent
    likely meant a real index. Cross-index search must be opt-in via
    a comma-list."""
    with pytest.raises(ValueError, match="wildcard"):
        _run(connector.execute({"index": "*", "query": {"match_all": {}}}))


def test_all_keyword_index_is_rejected(connector: ElasticsearchConnector):
    """``_all`` is the legacy ES wildcard — same rule."""
    with pytest.raises(ValueError, match="wildcard"):
        _run(connector.execute({"index": "_all", "query": {"match_all": {}}}))


def test_empty_index_string_is_rejected(connector: ElasticsearchConnector):
    """Whitespace / empty string slips past a naive truthy check."""
    with pytest.raises(ValueError, match="must specify an index"):
        _run(connector.execute({"index": "   ", "query": {"match_all": {}}}))


def test_string_query_without_index_also_rejected(
    connector: ElasticsearchConnector,
):
    """JSON-encoded string form goes through the same dispatch path."""
    encoded = json.dumps({"query": {"match_all": {}}})
    with pytest.raises(ValueError, match="must specify an index"):
        _run(connector.execute(encoded))


# ---------------------------------------------------------------------
# Valid index passes the dispatch (mocked client)
# ---------------------------------------------------------------------


def test_valid_index_reaches_client(monkeypatch):
    """``{index: "orders", query: {...}}`` reaches the ES client with
    the right index argument. Capture via monkeypatch so we don't
    need a live server."""
    captured: dict = {}

    class _StubClient:
        async def search(self, index, body):
            captured["index"] = index
            captured["body"] = body
            return {"hits": {"hits": [], "total": {"value": 0}}}

    c = ElasticsearchConnector({"host": "localhost"})
    c._client = _StubClient()
    _run(c.execute({"index": "orders", "query": {"match_all": {}}}))
    assert captured["index"] == "orders"
    assert "match_all" in captured["body"]["query"]


def test_comma_list_index_is_accepted(monkeypatch):
    """Multi-index lookup via comma-separated list is the explicit
    opt-in for cross-index search."""
    captured: dict = {}

    class _StubClient:
        async def search(self, index, body):
            captured["index"] = index
            return {"hits": {"hits": [], "total": {"value": 0}}}

    c = ElasticsearchConnector({"host": "localhost"})
    c._client = _StubClient()
    _run(c.execute({
        "index": "orders,customers",
        "query": {"match_all": {}},
    }))
    assert captured["index"] == "orders,customers"


# ---------------------------------------------------------------------
# Pin the error message — agents read it to recover.
# ---------------------------------------------------------------------


def test_error_message_constant_names_wrapping_shape():
    msg = _ES_INDEX_REQUIRED_MSG
    assert "index" in msg
    assert "\"index\":" in msg
    assert "wildcard" in msg.lower()
