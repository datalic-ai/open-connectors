"""describe_table reports the schema Weaviate declares: typed properties
(no sampling needed), vector columns with dimensions + distance metric +
vectorizer, the uuid primary key, and the object count."""

import asyncio

from weaviate.collections.classes.config import VectorDistances

from tests.fake_client import (
    FakeWeaviateClient,
    agg_return,
    collection_config,
    make_connector,
    named_vector,
    obj,
    prop,
)


def _run(coro):
    return asyncio.new_event_loop().run_until_complete(coro)


def test_declared_properties_are_reported_with_types():
    fake = FakeWeaviateClient()
    fake.add_collection(
        "Articles",
        config=collection_config(
            properties=[
                prop("title", "text", description="headline"),
                prop("views", "int"),
                prop("rating", "number"),
                prop("published", "boolean"),
                prop("created_at", "date"),
                prop("tags", "text[]"),
            ],
            vector_config={"default": named_vector()},
        ),
        query_objects=[obj("dddddddd-dddd-dddd-dddd-dddddddddddd",
                           vector={"default": [0.0] * 384})],
        aggregate_result=agg_return(42),
    )
    schema = _run(make_connector(fake).describe_table("Articles"))
    by_name = {c.name: c for c in schema.columns}

    assert schema.database_type == "weaviate"
    assert schema.table_type == "COLLECTION"
    assert schema.row_count == 42

    assert by_name["id"].primary_key is True
    assert by_name["id"].native_type == "uuid"

    assert by_name["title"].data_type == "string"
    assert by_name["title"].native_type == "text"
    assert by_name["title"].description == "headline"
    assert by_name["views"].data_type == "integer"
    assert by_name["rating"].data_type == "float"
    assert by_name["published"].data_type == "boolean"
    assert by_name["created_at"].data_type == "datetime"
    assert by_name["tags"].data_type == "array"


def test_vector_column_reports_dims_metric_and_vectorizer():
    fake = FakeWeaviateClient()
    fake.add_collection(
        "Articles",
        config=collection_config(
            vector_config={
                "default": named_vector(
                    vectorizer="text2vec-openai",
                    metric=VectorDistances.COSINE,
                ),
            },
        ),
        query_objects=[obj("eeeeeeee-eeee-eeee-eeee-eeeeeeeeeeee",
                           vector={"default": [0.0] * 1536})],
        aggregate_result=agg_return(1),
    )
    schema = _run(make_connector(fake).describe_table("Articles"))
    by_name = {c.name: c for c in schema.columns}

    vec = by_name["default"]
    assert vec.data_type == "array"
    assert vec.native_type == "vector(1536, cosine)"
    assert "vectorizer=text2vec-openai" in vec.description
    # The ADR rule: a server-side vectorizer is reported, never used.
    assert "never embeds" in vec.description
    assert "score_kind=distance" in vec.description


def test_nested_object_property_surfaces_one_level_dotted():
    fake = FakeWeaviateClient()
    fake.add_collection(
        "Articles",
        config=collection_config(
            properties=[
                prop("author", "object", nested=[
                    prop("name", "text"), prop("age", "int"),
                ]),
            ],
        ),
        aggregate_result=agg_return(0),
    )
    schema = _run(make_connector(fake).describe_table("Articles"))
    names = [c.name for c in schema.columns]
    assert "author" in names
    assert "author.name" in names
    assert "author.age" in names


def test_multi_tenant_collection_has_no_count_without_a_tenant():
    """Counts are per tenant; describing the shared schema without a tenant
    reports the declared columns but row_count None."""
    fake = FakeWeaviateClient()
    fake.add_collection(
        "TenantDocs",
        config=collection_config(
            properties=[prop("title", "text")], mt_enabled=True,
        ),
        tenant_names=["acme"],
    )
    schema = _run(make_connector(fake).describe_table("TenantDocs"))
    assert schema.row_count is None
    assert {c.name for c in schema.columns} >= {"id", "title"}
    # No aggregate call was attempted without a tenant.
    assert not [c for c in fake.calls if c[0] == "over_all"]


def test_multi_tenant_count_with_tenant_via_schema_slot():
    fake = FakeWeaviateClient()
    fake.add_collection(
        "TenantDocs",
        config=collection_config(mt_enabled=True),
        tenant_names=["acme"],
        aggregate_result=agg_return(7),
    )
    schema = _run(make_connector(fake).describe_table("TenantDocs", schema="acme"))
    assert schema.row_count == 7
    assert fake.last_call("over_all")["_tenant"] == "acme"
