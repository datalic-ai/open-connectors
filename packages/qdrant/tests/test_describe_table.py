"""describe_table: vector size + metric per (named) vector, declared payload
schema, and sampled undeclared payload fields."""

import asyncio

from qdrant_client import models

from datalic_qdrant import QdrantConnector
from tests.fake_client import FakeQdrantClient, collection_info, payload_index, record


def _run(coro):
    return asyncio.new_event_loop().run_until_complete(coro)


def _connector(fake):
    conn = QdrantConnector({"host": "localhost"})
    conn._client = fake
    return conn


def test_single_unnamed_vector_surfaces_as_vector_column():
    fake = FakeQdrantClient(
        infos={"articles": collection_info(
            models.VectorParams(size=384, distance=models.Distance.COSINE),
            points_count=12,
            payload_schema={"lang": payload_index("keyword")},
        )},
        scroll_result=([], None),
    )
    schema = _run(_connector(fake).describe_table("articles"))
    assert schema.table_type == "COLLECTION"
    assert schema.row_count == 12
    by_name = {c.name: c for c in schema.columns}

    assert schema.columns[0].name == "id"
    assert schema.columns[0].primary_key is True

    vec = by_name["vector"]
    assert vec.native_type == "vector(384, Cosine)"
    assert "similarity" in vec.description

    assert by_name["lang"].native_type == "keyword"
    assert by_name["lang"].data_type == "string"


def test_named_vectors_each_get_a_column_with_their_own_metric():
    fake = FakeQdrantClient(
        infos={"multi": collection_info({
            "text": models.VectorParams(size=768, distance=models.Distance.COSINE),
            "img": models.VectorParams(size=512, distance=models.Distance.EUCLID),
        })},
        scroll_result=([], None),
    )
    schema = _run(_connector(fake).describe_table("multi"))
    by_name = {c.name: c for c in schema.columns}
    assert by_name["text"].native_type == "vector(768, Cosine)"
    assert "similarity" in by_name["text"].description
    assert by_name["img"].native_type == "vector(512, Euclid)"
    assert "distance" in by_name["img"].description


def test_undeclared_payload_fields_are_discovered_by_sampling():
    """Payloads are schemaless: a field with no payload index only exists on
    the points, so describe_table samples a few and types what it finds
    (bool checked before int — True must not surface as integer)."""
    fake = FakeQdrantClient(
        infos={"articles": collection_info(
            models.VectorParams(size=4, distance=models.Distance.COSINE),
            payload_schema={"lang": payload_index("keyword")},
        )},
        scroll_result=(
            [record(1, {"lang": "en", "views": 42, "featured": True})], None,
        ),
    )
    schema = _run(_connector(fake).describe_table("articles"))
    by_name = {c.name: c for c in schema.columns}

    assert by_name["views"].native_type == "integer (sampled)"
    assert by_name["views"].data_type == "integer"
    assert by_name["featured"].native_type == "bool (sampled)"
    assert by_name["featured"].data_type == "boolean"
    # Declared fields keep their index type, not a sampled one.
    assert by_name["lang"].native_type == "keyword"
