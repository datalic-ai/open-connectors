"""Regression: bare Query DSL dicts must not silently fall back to
``index="*"`` (cross-index wildcard search).

Mirror of ``datalic-elasticsearch/tests/test_index_required.py`` — same
bug shape, same fix.
"""

from __future__ import annotations

import asyncio
import json

import pytest

from datalic_opensearch.connector import (
    OpenSearchConnector,
    _OS_INDEX_REQUIRED_MSG,
)


def _run(coro):
    return asyncio.new_event_loop().run_until_complete(coro)


@pytest.fixture
def connector() -> OpenSearchConnector:
    return OpenSearchConnector({"host": "localhost"})


def test_query_without_index_is_rejected(connector: OpenSearchConnector):
    with pytest.raises(ValueError, match="must specify an index"):
        _run(connector.execute({"query": {"match_all": {}}}))


def test_explicit_wildcard_index_is_rejected(connector: OpenSearchConnector):
    with pytest.raises(ValueError, match="wildcard"):
        _run(connector.execute({"index": "*", "query": {"match_all": {}}}))


def test_all_keyword_index_is_rejected(connector: OpenSearchConnector):
    with pytest.raises(ValueError, match="wildcard"):
        _run(connector.execute({"index": "_all", "query": {"match_all": {}}}))


def test_empty_index_string_is_rejected(connector: OpenSearchConnector):
    with pytest.raises(ValueError, match="must specify an index"):
        _run(connector.execute({"index": "   ", "query": {"match_all": {}}}))


def test_string_query_without_index_also_rejected(
    connector: OpenSearchConnector,
):
    encoded = json.dumps({"query": {"match_all": {}}})
    with pytest.raises(ValueError, match="must specify an index"):
        _run(connector.execute(encoded))


def test_valid_index_reaches_client():
    captured: dict = {}

    class _StubClient:
        async def search(self, index, body):
            captured["index"] = index
            captured["body"] = body
            return {"hits": {"hits": [], "total": {"value": 0}}}

    c = OpenSearchConnector({"host": "localhost"})
    c._client = _StubClient()
    _run(c.execute({"index": "orders", "query": {"match_all": {}}}))
    assert captured["index"] == "orders"
    assert "match_all" in captured["body"]["query"]


def test_comma_list_index_is_accepted():
    captured: dict = {}

    class _StubClient:
        async def search(self, index, body):
            captured["index"] = index
            return {"hits": {"hits": [], "total": {"value": 0}}}

    c = OpenSearchConnector({"host": "localhost"})
    c._client = _StubClient()
    _run(c.execute({
        "index": "orders,customers",
        "query": {"match_all": {}},
    }))
    assert captured["index"] == "orders,customers"


def test_error_message_constant_names_wrapping_shape():
    msg = _OS_INDEX_REQUIRED_MSG
    assert "index" in msg
    assert "\"index\":" in msg
    assert "wildcard" in msg.lower()
