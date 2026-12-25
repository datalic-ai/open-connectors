"""Elasticsearch SupportsObjectDDL — index mapping+settings and template body.

Elasticsearch has no SQL CREATE, so an object's "definition" is its native
config JSON: an index's settings+mappings, an index template's body. A fake ES
client returns canned ``indices.get`` / ``indices.get_index_template`` blocks.
Asserts protocol satisfaction, that a non-DDL/unknown category raises before
any client call, that index DDL renders mapping+settings JSON, that template
DDL renders the template body, and that a missing object raises.
"""
from __future__ import annotations

import asyncio
import json

import pytest

from datalic_db_core import SupportsObjectDDL
from datalic_elasticsearch.connector import ElasticsearchConnector


def _run(coro):
    return asyncio.new_event_loop().run_until_complete(coro)


class _FakeIndices:
    def __init__(self):
        self.calls = []

    async def get(self, index):
        self.calls.append(("get", index))
        return {
            "orders": {
                "aliases": {"orders_read": {}},
                "settings": {"index": {"number_of_shards": "1"}},
                "mappings": {"properties": {"id": {"type": "keyword"}}},
            },
        }

    async def get_index_template(self, name=None):
        self.calls.append(("get_index_template", name))
        return {
            "index_templates": [
                {
                    "name": "logs_template",
                    "index_template": {
                        "index_patterns": ["logs-*"],
                        "template": {"settings": {"index": {"number_of_replicas": "1"}}},
                    },
                },
            ]
        }


class _FakeES:
    def __init__(self):
        self.indices = _FakeIndices()


def _conn():
    c = ElasticsearchConnector.__new__(ElasticsearchConnector)
    c._client = _FakeES()
    return c


def test_connector_satisfies_protocol():
    assert isinstance(_conn(), SupportsObjectDDL)


def test_non_ddl_category_raises_without_touching_client():
    conn = _conn()
    with pytest.raises(ValueError, match="no DDL for object category: aliases"):
        _run(conn.get_object_ddl("orders_read", "aliases"))
    assert conn._client.indices.calls == []  # rejected before any client call


def test_unknown_category_raises_without_touching_client():
    conn = _conn()
    with pytest.raises(ValueError, match="no DDL for object category: bogus"):
        _run(conn.get_object_ddl("whatever", "bogus"))
    assert conn._client.indices.calls == []


def test_index_ddl_renders_settings_and_mappings_json():
    conn = _conn()
    ddl = _run(conn.get_object_ddl("orders", "indices"))
    parsed = json.loads(ddl)
    # Only the definition-bearing parts are rendered; aliases are dropped.
    assert set(parsed.keys()) == {"settings", "mappings"}
    assert parsed["settings"]["index"]["number_of_shards"] == "1"
    assert parsed["mappings"]["properties"]["id"]["type"] == "keyword"
    assert "aliases" not in parsed
    assert conn._client.indices.calls == [("get", "orders")]


def test_index_ddl_is_pretty_printed():
    conn = _conn()
    ddl = _run(conn.get_object_ddl("orders", "indices"))
    assert "\n" in ddl and "  " in ddl  # indent=2


def test_missing_index_raises():
    conn = _conn()
    with pytest.raises(ValueError, match="index not found: ghost"):
        _run(conn.get_object_ddl("ghost", "indices"))


def test_index_template_ddl_renders_template_body():
    conn = _conn()
    ddl = _run(conn.get_object_ddl("logs_template", "index_templates"))
    parsed = json.loads(ddl)
    assert parsed["index_patterns"] == ["logs-*"]
    assert parsed["template"]["settings"]["index"]["number_of_replicas"] == "1"
    assert conn._client.indices.calls == [("get_index_template", "logs_template")]


def test_missing_index_template_raises():
    conn = _conn()
    with pytest.raises(ValueError, match="index template not found: gone_template"):
        _run(conn.get_object_ddl("gone_template", "index_templates"))
