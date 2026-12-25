"""Protocol compliance + capability flags + list/version/stats normalization."""

import asyncio

from qdrant_client import models

from datalic_db_core import (
    DatabaseConnector,
    SupportsDDL,
    SupportsExplain,
    SupportsSample,
    SupportsTableStats,
    SupportsVectorSearch,
)

from datalic_qdrant import CAPABILITIES, QdrantConnector
from tests.fake_client import FakeQdrantClient, collection_info, scored_point


def _run(coro):
    return asyncio.new_event_loop().run_until_complete(coro)


def _connector(fake=None):
    conn = QdrantConnector({"host": "localhost"})
    conn._client = fake or FakeQdrantClient()
    return conn


class TestCapabilities:
    def test_vector_search_enabled(self):
        assert CAPABILITIES.vector_search is True

    def test_sample_enabled(self):
        assert CAPABILITIES.sample is True

    def test_paging_enabled(self):
        assert CAPABILITIES.paging is True

    def test_database_stats_enabled(self):
        assert CAPABILITIES.database_stats is True

    def test_write_disabled(self):
        assert CAPABILITIES.write is False

    def test_explain_disabled(self):
        assert CAPABILITIES.explain is False

    def test_ddl_disabled(self):
        assert CAPABILITIES.ddl is False


class TestProtocolCompliance:
    def test_is_database_connector(self):
        assert isinstance(_connector(), DatabaseConnector)

    def test_supports_vector_search(self):
        assert isinstance(_connector(), SupportsVectorSearch)

    def test_supports_sample(self):
        assert isinstance(_connector(), SupportsSample)

    def test_supports_table_stats(self):
        assert isinstance(_connector(), SupportsTableStats)

    def test_does_not_support_explain(self):
        assert not isinstance(_connector(), SupportsExplain)

    def test_does_not_support_ddl(self):
        assert not isinstance(_connector(), SupportsDDL)


def test_list_tables_contract_shape():
    fake = FakeQdrantClient(collections=["b_articles", "a_products"])
    tables = _run(_connector(fake).list_tables())
    assert tables == [
        {"name": "a_products", "schema": None, "fully_qualified": "a_products"},
        {"name": "b_articles", "schema": None, "fully_qualified": "b_articles"},
    ]


def test_get_version():
    fake = FakeQdrantClient(version="1.15.1")
    assert _run(_connector(fake).get_version()) == "Qdrant 1.15.1"


def test_get_database_stats_sums_points_across_collections():
    fake = FakeQdrantClient(
        collections=["a", "b"],
        infos={
            "a": collection_info(
                models.VectorParams(size=2, distance=models.Distance.COSINE),
                points_count=10,
            ),
            "b": collection_info(
                models.VectorParams(size=2, distance=models.Distance.DOT),
                points_count=5,
            ),
        },
        version="1.15.1",
    )
    stats = _run(_connector(fake).get_database_stats())
    assert stats.database_type == "qdrant"
    assert stats.table_count == 2
    assert stats.extra["total_points"] == 15
    assert stats.version == "Qdrant 1.15.1"


def test_vector_search_wraps_the_search_op():
    fake = FakeQdrantClient(
        infos={"articles": collection_info(
            models.VectorParams(size=2, distance=models.Distance.COSINE)
        )},
        query_points_result=[scored_point(1, 0.9, {"title": "a"})],
    )
    conn = _connector(fake)
    resp = _run(conn.vector_search(
        "articles", [0.1, 0.2], top_k=3,
        filter={"must": [{"key": "lang", "match": {"value": "en"}}]},
    ))
    call = fake.last_call("query_points")
    assert call["limit"] == 3
    assert isinstance(call["query_filter"], models.Filter)
    assert resp.rows[0]["score_kind"] == "similarity"


def test_sample_uses_scroll_not_search():
    fake = FakeQdrantClient(scroll_result=([], None))
    _run(_connector(fake).sample("articles", limit=5))
    assert fake.last_call("scroll")["limit"] == 5
