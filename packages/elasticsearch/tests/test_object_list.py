"""Elasticsearch object catalog (SupportsObjectList) — search-engine taxonomy.

Pins that the connector exposes the six Elasticsearch object categories
(indices, aliases, index templates, component templates, ingest pipelines,
data streams) rather than a relational table/view set, that dot-prefixed
system objects are skipped, and that an unknown category raises rather than
returning a misleading empty list.
"""
from __future__ import annotations

import asyncio

import pytest

from datalic_db_core import SupportsObjectList
from datalic_elasticsearch.connector import ElasticsearchConnector


def _run(coro):
    return asyncio.new_event_loop().run_until_complete(coro)


class _FakeIndices:
    async def get(self, index):
        # Index names -> mapping blocks; one dot-prefixed system index.
        return {"orders": {}, "customers": {}, ".kibana": {}}

    async def get_alias(self, index):
        return {
            "orders": {"aliases": {"orders_read": {}, ".system_alias": {}}},
            "customers": {"aliases": {"all_customers": {}}},
        }

    async def get_index_template(self):
        return {
            "index_templates": [
                {"name": "logs_template"},
                {"name": "metrics_template"},
                {"name": ".system_template"},
            ]
        }

    async def get_data_stream(self):
        return {
            "data_streams": [
                {"name": "logs-app"},
                {"name": "metrics-host"},
            ]
        }


class _FakeCluster:
    async def get_component_template(self):
        return {
            "component_templates": [
                {"name": "settings_component"},
                {"name": "mappings_component"},
            ]
        }


class _FakeIngest:
    async def get_pipeline(self):
        return {
            "enrich_pipeline": {"processors": []},
            "geoip_pipeline": {"processors": []},
        }


class _FakeES:
    def __init__(self):
        self.indices = _FakeIndices()
        self.cluster = _FakeCluster()
        self.ingest = _FakeIngest()


def _conn():
    c = ElasticsearchConnector.__new__(ElasticsearchConnector)
    c._client = _FakeES()
    return c


def test_connector_supports_object_list():
    assert isinstance(_conn(), SupportsObjectList)


def test_category_keys_are_the_search_engine_taxonomy():
    cats = _run(_conn().list_object_categories())
    assert [c.key for c in cats] == [
        "indices",
        "aliases",
        "index_templates",
        "component_templates",
        "ingest_pipelines",
        "data_streams",
    ]


def test_unknown_category_raises():
    with pytest.raises(ValueError, match="unknown object category: bogus"):
        _run(_conn().list_objects("bogus"))


def test_list_indices_skips_dot_prefixed_system_indices():
    objs = _run(_conn().list_objects("indices"))
    assert [o.name for o in objs] == ["customers", "orders"]
    assert all(o.category == "indices" for o in objs)
    assert all(o.native_type == "INDEX" for o in objs)


def test_list_aliases_collects_names_and_skips_system():
    objs = _run(_conn().list_objects("aliases"))
    assert [o.name for o in objs] == ["all_customers", "orders_read"]
    assert all(o.native_type == "ALIAS" for o in objs)


def test_list_index_templates_skips_system():
    objs = _run(_conn().list_objects("index_templates"))
    assert [o.name for o in objs] == ["logs_template", "metrics_template"]
    assert all(o.native_type == "INDEX TEMPLATE" for o in objs)


def test_list_component_templates():
    objs = _run(_conn().list_objects("component_templates"))
    assert [o.name for o in objs] == ["mappings_component", "settings_component"]
    assert all(o.native_type == "COMPONENT TEMPLATE" for o in objs)


def test_list_ingest_pipelines_returns_pipeline_ids():
    objs = _run(_conn().list_objects("ingest_pipelines"))
    assert [o.name for o in objs] == ["enrich_pipeline", "geoip_pipeline"]
    assert all(o.native_type == "PIPELINE" for o in objs)


def test_list_data_streams_returns_names():
    objs = _run(_conn().list_objects("data_streams"))
    assert [o.name for o in objs] == ["logs-app", "metrics-host"]
    assert all(o.native_type == "DATA STREAM" for o in objs)
