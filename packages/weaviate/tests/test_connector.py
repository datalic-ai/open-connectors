"""Connection metadata, vector_search wrapper, sample, and stats."""

import asyncio

from tests.fake_client import (
    FakeWeaviateClient,
    agg_return,
    collection_config,
    make_connector,
    named_vector,
    obj,
)


def _run(coro):
    return asyncio.new_event_loop().run_until_complete(coro)


def test_get_version_reads_meta():
    fake = FakeWeaviateClient(version="1.27.3")
    assert _run(make_connector(fake).get_version()) == "Weaviate 1.27.3"


def test_list_tables_returns_sorted_mapping_form():
    fake = FakeWeaviateClient()
    fake.add_collection("Zebra", config=collection_config())
    fake.add_collection("Alpha", config=collection_config())
    tables = _run(make_connector(fake).list_tables())
    assert [t["name"] for t in tables] == ["Alpha", "Zebra"]
    assert tables[0]["schema"] is None
    assert tables[0]["fully_qualified"] == "Alpha"


def test_vector_search_wraps_the_near_vector_op():
    fake = FakeWeaviateClient()
    fake.add_collection(
        "Articles",
        config=collection_config(vector_config={"default": named_vector()}),
        query_objects=[
            obj("ffffffff-ffff-ffff-ffff-ffffffffffff", {"title": "a"}, distance=0.1),
        ],
    )
    resp = _run(make_connector(fake).vector_search(
        "Articles", [0.1, 0.2], top_k=5,
        filter={"path": "lang", "op": "eq", "value": "en"},
    ))
    call = fake.last_call("near_vector")
    assert call["near_vector"] == [0.1, 0.2]
    assert call["limit"] == 5
    assert call["filters"] is not None
    assert resp.rows[0]["score_kind"] == "distance"


def test_sample_uses_the_fetch_op():
    fake = FakeWeaviateClient()
    fake.add_collection(
        "Articles",
        config=collection_config(),
        query_objects=[obj("99999999-9999-9999-9999-999999999999", {"title": "a"})],
    )
    resp = _run(make_connector(fake).sample("Articles", limit=3))
    assert fake.last_call("fetch_objects")["limit"] == 3
    assert resp.row_count == 1


def test_get_database_stats_counts_objects_and_skips_multi_tenant():
    fake = FakeWeaviateClient(version="1.27.3")
    fake.add_collection(
        "Articles", config=collection_config(), aggregate_result=agg_return(10),
    )
    fake.add_collection(
        "Products", config=collection_config(), aggregate_result=agg_return(5),
    )
    fake.add_collection(
        "TenantDocs", config=collection_config(mt_enabled=True),
        tenant_names=["acme"],
    )
    stats = _run(make_connector(fake).get_database_stats())
    assert stats.database_type == "weaviate"
    assert stats.version == "Weaviate 1.27.3"
    assert stats.table_count == 3
    assert stats.extra["total_objects"] == 15
    assert stats.extra["multi_tenant_collections"] == ["TenantDocs"]


def test_get_table_stats_reports_count_and_tenancy():
    fake = FakeWeaviateClient()
    fake.add_collection(
        "Articles", config=collection_config(), aggregate_result=agg_return(10),
    )
    stats = _run(make_connector(fake).get_table_stats("Articles"))
    assert stats.row_count == 10
    assert stats.extra["multi_tenancy"] is False

    fake.add_collection(
        "TenantDocs", config=collection_config(mt_enabled=True),
        tenant_names=["acme", "globex"], aggregate_result=agg_return(4),
    )
    stats = _run(make_connector(fake).get_table_stats("TenantDocs"))
    assert stats.row_count is None
    assert stats.extra == {"multi_tenancy": True, "tenant_count": 2}

    stats = _run(make_connector(fake).get_table_stats("TenantDocs", schema="acme"))
    assert stats.row_count == 4
