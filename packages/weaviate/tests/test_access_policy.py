"""Weaviate SupportsAccessPolicy + policy-scoped execution.

``apply_access_policy`` is a pure scope builder — tests assert on the
emitted scope document (``{"filter": [docs...], "property_includes":
[fields...]}``). ``execute_scoped`` composes the scope into the request:
the tests prove the policy filters land in one Filter.all_of composition
with the caller's filter (AND semantics), the return_properties projection
is forced, and inexpressible shapes are refused instead of run unscoped."""

import asyncio

import pytest
from weaviate.classes.query import Filter

from datalic_db_core import (
    AccessDenied,
    AccessPolicy,
    ObjectPolicy,
    ObjectRef,
    Permission,
    SupportsAccessPolicy,
)

from tests.fake_client import (
    FakeWeaviateClient,
    agg_group,
    agg_grouped,
    agg_text,
    collection_config,
    make_connector,
    obj,
)


def _run(coro):
    return asyncio.new_event_loop().run_until_complete(coro)


# Weaviate has no logical schema — a collection is a top-level name.
ARTICLES = ObjectRef(database="weaviate", name="Articles")
FIELDS = ["id", "title", "tenant_id", "ssn"]

TENANT_FILTER = '{"path": "tenant_id", "op": "eq", "value": "t1"}'


def _connector(fake=None):
    return make_connector(fake or FakeWeaviateClient())


def _policy(**kwargs) -> AccessPolicy:
    return AccessPolicy(
        objects={ARTICLES: ObjectPolicy(permission=Permission.READ, **kwargs)}
    )


def test_connector_satisfies_the_protocol():
    assert isinstance(_connector(), SupportsAccessPolicy)


# --- Scope composition (apply_access_policy) ---


def test_denied_property_never_appears_in_property_includes():
    scope = _connector().apply_access_policy(
        ARTICLES, _policy(deny_columns=frozenset({"ssn"})), FIELDS
    )
    assert "ssn" not in scope["property_includes"]
    assert scope["property_includes"] == ["id", "title", "tenant_id"]


def test_row_filter_becomes_a_filter_document():
    scope = _connector().apply_access_policy(
        ARTICLES, _policy(row_filters=(TENANT_FILTER,)), FIELDS
    )
    assert scope["filter"] == [
        {"path": "tenant_id", "op": "eq", "value": "t1"}
    ]


def test_masked_id_is_refused_not_half_enforced():
    """Object uuids come back as object metadata outside the properties, so
    the return_properties projection cannot suppress them — the scope must
    be refused, never emitted leaky."""
    with pytest.raises(AccessDenied, match="id"):
        _connector().apply_access_policy(
            ARTICLES, _policy(deny_columns=frozenset({"id"})), FIELDS
        )


def test_non_json_row_filter_is_refused_not_dropped():
    with pytest.raises(AccessDenied, match="not valid JSON"):
        _connector().apply_access_policy(
            ARTICLES, _policy(row_filters=("tenant_id = 't1'",)), FIELDS
        )


def test_inexpressible_row_filter_is_refused():
    """A syntactically-valid JSON object that is not in this repo's filter
    shape (an inexpressible policy shape) is refused loudly."""
    with pytest.raises(AccessDenied, match="valid Weaviate filter"):
        _connector().apply_access_policy(
            ARTICLES, _policy(row_filters=('{"sql": "tenant = 1"}',)), FIELDS
        )


def test_subject_placeholder_binds_structurally():
    scope = _connector().apply_access_policy(
        ARTICLES,
        _policy(row_filters=('{"path": "tenant_id", "op": "eq", "value": ":subject"}',)),
        FIELDS,
        subject="tenant-42",
    )
    assert scope["filter"] == [
        {"path": "tenant_id", "op": "eq", "value": "tenant-42"}
    ]


def test_templated_filter_without_subject_is_refused():
    with pytest.raises(AccessDenied):
        _connector().apply_access_policy(
            ARTICLES,
            _policy(row_filters=('{"path": "tenant_id", "op": "eq", "value": ":subject"}',)),
            FIELDS,
        )


# --- Scoped execution (execute_scoped) ---


def _scope(**kwargs):
    scope = {
        "filter": [{"path": "tenant_id", "op": "eq", "value": "t1"}],
        "property_includes": ["title", "tenant_id"],
    }
    scope.update(kwargs)
    return {"Articles": scope}


def _fake(**kwargs) -> FakeWeaviateClient:
    fake = FakeWeaviateClient()
    fake.add_collection("Articles", config=collection_config(), **kwargs)
    return fake


def test_policy_filter_is_merged_via_all_of():
    """The load-bearing merge: the user's own filter survives AND the
    policy filter is appended — both reach the server inside one
    Filter.all_of composition."""
    fake = _fake(query_objects=[
        obj("cccccccc-cccc-cccc-cccc-cccccccccccc", {"title": "a"}, distance=0.2),
    ])
    conn = _connector(fake)
    _run(conn.execute_scoped(
        {
            "op": "near_vector", "collection": "Articles", "vector": [0.1, 0.2],
            "filters": {"path": "lang", "op": "eq", "value": "en"},
        },
        _scope(),
    ))
    sent = fake.last_call("near_vector")["filters"]
    assert type(sent).__name__ == "_FilterAnd"
    assert sent.filters == [
        Filter.by_property("lang").equal("en"),
        Filter.by_property("tenant_id").equal("t1"),
    ]


def test_scope_forces_the_return_properties_projection():
    fake = _fake()
    conn = _connector(fake)
    _run(conn.execute_scoped(
        {
            "op": "fetch", "collection": "Articles",
            "return_properties": ["title", "ssn"],  # caller asks for a masked field
        },
        _scope(),
    ))
    # Overridden, never merged: only the policy-visible properties.
    assert fake.last_call("fetch_objects")["return_properties"] == [
        "title", "tenant_id",
    ]


def test_bm25_and_fetch_get_the_same_filter_merge():
    # A single policy clause with no user filter compiles to just that
    # clause (Filter.all_of collapses a one-element AND to the element).
    fake = _fake()
    conn = _connector(fake)
    _run(conn.execute_scoped(
        {"op": "bm25", "collection": "Articles", "query": "x"}, _scope(),
    ))
    sent = fake.last_call("bm25")["filters"]
    assert sent == Filter.by_property("tenant_id").equal("t1")

    _run(conn.execute_scoped(
        {"op": "fetch", "collection": "Articles"}, _scope(),
    ))
    sent = fake.last_call("fetch_objects")["filters"]
    assert sent == Filter.by_property("tenant_id").equal("t1")


def test_include_vector_is_refused_on_a_scoped_collection():
    conn = _connector()
    with pytest.raises(ValueError, match="include_vector"):
        _run(conn.execute_scoped(
            {
                "op": "near_vector", "collection": "Articles",
                "vector": [0.1], "include_vector": True,
            },
            _scope(),
        ))


def test_aggregate_over_visible_properties_is_wrapped_not_refused():
    fake = _fake(aggregate_result=agg_grouped([
        agg_group("tenant_id", "t1", 3, {"title": agg_text(count=3)}),
    ]))
    conn = _connector(fake)
    resp = _run(conn.execute_scoped(
        {
            "op": "aggregate", "collection": "Articles",
            "group_by": "tenant_id",
            "metrics": [{"property": "title", "type": "text", "metrics": ["count"]}],
        },
        _scope(),
    ))
    sent = fake.last_call("over_all")["filters"]
    assert sent == Filter.by_property("tenant_id").equal("t1")
    assert resp.rows == [{"tenant_id": "t1", "total_count": 3, "title_count": 3}]


def test_aggregate_referencing_masked_property_is_refused():
    """A mean/sum/count over a masked property leaks its values through the
    metric — the projection cannot cover aggregate outputs, so fail closed."""
    conn = _connector()
    with pytest.raises(ValueError, match="ssn"):
        _run(conn.execute_scoped(
            {
                "op": "aggregate", "collection": "Articles",
                "metrics": [{"property": "ssn", "metrics": ["count"]}],
            },
            _scope(),
        ))
    with pytest.raises(ValueError, match="ssn"):
        _run(conn.execute_scoped(
            {"op": "aggregate", "collection": "Articles", "group_by": "ssn"},
            _scope(),
        ))


def test_unscoped_collection_runs_the_plain_path():
    fake = FakeWeaviateClient()
    fake.add_collection("Other", config=collection_config())
    conn = _connector(fake)
    _run(conn.execute_scoped(
        {"op": "fetch", "collection": "Other"}, _scope(),
    ))
    assert fake.last_call("fetch_objects")["filters"] is None


def test_malformed_scope_is_refused():
    conn = _connector()
    with pytest.raises(ValueError, match="malformed scope"):
        _run(conn.execute_scoped(
            {"op": "fetch", "collection": "Articles"},
            {"Articles": {"filter": "not-a-list", "property_includes": []}},
        ))
