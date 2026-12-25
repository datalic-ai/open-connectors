"""Connector surface: list_tables (TableRef mapping form with partitions),
describe_table (declared schema + dim + metric + load state), search-row
normalization, vector_search wrapper, version and stats."""

from __future__ import annotations

import pytest
from pymilvus import DataType

from tests.conftest import (
    FakeCollection,
    make_connector,
)

pytestmark = pytest.mark.asyncio


class TestListTables:
    async def test_mapping_form_with_partitions(self, connector):
        tables = await connector.list_tables()
        assert tables == [{
            "name": "articles",
            "schema": None,
            "fully_qualified": "articles",
            "partitions": ["_default", "archive"],
        }]


class TestDescribeTable:
    async def test_declared_schema_with_types(self, connector):
        schema = await connector.describe_table("articles")
        assert schema.table_type == "COLLECTION"
        assert schema.database_type == "milvus"
        assert schema.row_count == 3

        by_name = {c.name: c for c in schema.columns}
        assert by_name["article_id"].primary_key is True
        assert by_name["article_id"].data_type == "integer"
        assert by_name["title"].data_type == "string"
        assert by_name["title"].native_type == "VARCHAR(256)"
        assert by_name["year"].data_type == "integer"
        assert by_name["featured"].data_type == "boolean"

    async def test_vector_column_reports_dim_and_metric(self, connector):
        schema = await connector.describe_table("articles")
        vec = next(c for c in schema.columns if c.name == "embedding")
        assert vec.data_type == "array"
        assert vec.native_type == "FLOAT_VECTOR(4)"
        assert "dimension 4" in vec.description
        assert "COSINE" in vec.description
        assert "similarity" in vec.description

    async def test_load_state_and_partitions_attributes(self, connector):
        schema = await connector.describe_table("articles")
        assert schema.load_state == "Loaded"
        assert schema.partitions == ["_default", "archive"]


class TestSearchNormalization:
    async def test_rows_carry_id_score_then_output_fields(self, connector):
        resp = await connector.execute({
            "collection": "articles", "op": "search",
            "data": [[1.0, 0.0, 0.0, 0.0]], "limit": 2,
        })
        row = resp.rows[0]
        assert row["id"] == 1  # nearest to [1,0,0,0]
        assert isinstance(row["score"], float)
        assert row["topic"] == "storage"
        assert list(row)[:2] == ["id", "score"]

    async def test_vector_field_excluded_by_default(self, connector):
        resp = await connector.execute({
            "collection": "articles", "op": "search",
            "data": [[1.0, 0.0, 0.0, 0.0]], "limit": 1,
        })
        assert "embedding" not in resp.rows[0]
        call = next(c for c in connector._client.calls if c[0] == "search")
        assert "embedding" not in call[1]["output_fields"]

    async def test_vector_field_included_when_requested(self, connector):
        resp = await connector.execute({
            "collection": "articles", "op": "search",
            "data": [[1.0, 0.0, 0.0, 0.0]], "limit": 1,
            "output_fields": ["topic", "embedding"],
        })
        assert resp.rows[0]["embedding"] == [1.0, 0.0, 0.0, 0.0]

    async def test_pk_not_duplicated_when_in_output_fields(self, connector):
        resp = await connector.execute({
            "collection": "articles", "op": "search",
            "data": [[1.0, 0.0, 0.0, 0.0]], "limit": 1,
            "output_fields": ["article_id", "topic"],
        })
        row = resp.rows[0]
        assert row["id"] == 1
        assert "article_id" not in row  # already surfaced as `id`

    async def test_multi_vector_search_carries_query_index(self, connector):
        resp = await connector.execute({
            "collection": "articles", "op": "search",
            "data": [[1.0, 0.0, 0.0, 0.0], [0.0, 1.0, 0.0, 0.0]], "limit": 1,
        })
        assert [r["query_index"] for r in resp.rows] == [0, 1]
        assert resp.rows[0]["id"] == 1 and resp.rows[1]["id"] == 2

    def test_legacy_id_keyed_hit_shape_still_reads(self):
        """pymilvus 2.4/2.5 returned the pk as a literal "id" hit key;
        2.6 uses the pk's actual field name. Both shapes must normalize
        to the same row."""
        from datalic_milvus.connector import _normalize_hit

        legacy = {"id": 7, "distance": 0.25, "entity": {"topic": "storage"}}
        modern = {"article_id": 7, "distance": 0.25,
                  "entity": {"topic": "storage"}}
        assert _normalize_hit(legacy, "article_id") == \
            _normalize_hit(modern, "article_id") == \
            {"id": 7, "score": 0.25, "topic": "storage"}

    async def test_colliding_entity_field_is_namespaced(self):
        """A scalar field literally named 'score' must not shadow the
        search score — it is surfaced as entity.score."""
        col = FakeCollection(
            "scored",
            fields=[
                {"name": "pk", "type": DataType.INT64, "params": {},
                 "is_primary": True},
                {"name": "score", "type": DataType.DOUBLE, "params": {}},
                {"name": "vec", "type": DataType.FLOAT_VECTOR,
                 "params": {"dim": 2}},
            ],
            records=[{"pk": 1, "score": 0.5, "vec": [1.0, 0.0]}],
            indexes={"vec": {"field_name": "vec", "index_type": "FLAT",
                             "metric_type": "L2"}},
        )
        connector = make_connector([col])
        resp = await connector.execute({
            "collection": "scored", "op": "search",
            "data": [[1.0, 0.0]], "limit": 1,
        })
        row = resp.rows[0]
        assert row["score"] == 0.0  # the search distance
        assert row["entity.score"] == 0.5  # the stored field


class TestVectorSearch:
    async def test_wrapper_over_search_op(self, connector):
        resp = await connector.vector_search(
            "articles", [0.0, 1.0, 0.0, 0.0], top_k=2,
        )
        assert resp.row_count == 2
        assert resp.rows[0]["id"] == 2
        call = next(c for c in connector._client.calls if c[0] == "search")
        assert call[1]["limit"] == 2

    async def test_filter_dict_compiled_in_this_repo(self, connector):
        await connector.vector_search(
            "articles", [0.0, 1.0, 0.0, 0.0], top_k=2,
            filter={"topic": {"$eq": 'inde"xing'}},
        )
        call = next(c for c in connector._client.calls if c[0] == "search")
        assert call[1]["filter"] == 'topic == "inde\\"xing"'

    async def test_inexpressible_filter_raises(self, connector):
        with pytest.raises(ValueError, match="unknown filter operator"):
            await connector.vector_search(
                "articles", [0.0, 1.0, 0.0, 0.0],
                filter={"topic": {"$regex": ".*"}},
            )

    async def test_empty_vector_raises(self, connector):
        with pytest.raises(ValueError, match="non-empty list"):
            await connector.vector_search("articles", [])


class TestMetadata:
    async def test_get_version(self, connector):
        assert await connector.get_version() == "Milvus v9.9-test"

    async def test_get_database_stats(self, connector):
        stats = await connector.get_database_stats()
        assert stats.database_type == "milvus"
        assert stats.table_count == 1
        assert stats.extra["total_entities"] == 3

    async def test_sample_uses_query_op(self, connector):
        resp = await connector.sample("articles", limit=2)
        assert resp.row_count == 2
        call = next(c for c in connector._client.calls if c[0] == "query")
        assert call[1]["limit"] == 2
