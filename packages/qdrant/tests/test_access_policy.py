"""Qdrant SupportsAccessPolicy + policy-scoped execution.

``apply_access_policy`` is a pure scope builder — tests assert on the
emitted scope document (``{"filter": [conditions...], "payload_includes":
[fields...]}``). ``execute_scoped`` composes the scope into the request:
the tests prove the policy conditions land in the request filter's ``must``
list (AND semantics), the payload projection is forced, and inexpressible
shapes are refused instead of run unscoped."""

import asyncio

import pytest
from qdrant_client import models

from datalic_db_core import (
    AccessDenied,
    AccessPolicy,
    ObjectPolicy,
    ObjectRef,
    Permission,
    SupportsAccessPolicy,
)

from datalic_qdrant import QdrantConnector
from tests.fake_client import (
    FakeQdrantClient,
    collection_info,
    record,
    scored_point,
)


def _run(coro):
    return asyncio.new_event_loop().run_until_complete(coro)


# Qdrant has no logical schema — a collection is a top-level name.
ARTICLES = ObjectRef(database="qdrant", name="articles")
FIELDS = ["id", "title", "tenant_id", "ssn"]

TENANT_FILTER = '{"key": "tenant_id", "match": {"value": "t1"}}'


def _connector(fake=None) -> QdrantConnector:
    conn = QdrantConnector({"host": "localhost"})
    conn._client = fake or FakeQdrantClient()
    return conn


def _policy(**kwargs) -> AccessPolicy:
    return AccessPolicy(
        objects={ARTICLES: ObjectPolicy(permission=Permission.READ, **kwargs)}
    )


def test_connector_satisfies_the_protocol():
    assert isinstance(_connector(), SupportsAccessPolicy)


# --- Scope composition (apply_access_policy) ---


def test_denied_field_never_appears_in_payload_includes():
    scope = _connector().apply_access_policy(
        ARTICLES, _policy(deny_columns=frozenset({"ssn"})), FIELDS
    )
    assert "ssn" not in scope["payload_includes"]
    assert scope["payload_includes"] == ["id", "title", "tenant_id"]


def test_row_filter_becomes_a_must_condition():
    scope = _connector().apply_access_policy(
        ARTICLES, _policy(row_filters=(TENANT_FILTER,)), FIELDS
    )
    assert scope["filter"] == [
        {"key": "tenant_id", "match": {"value": "t1"}}
    ]


def test_masked_id_is_refused_not_half_enforced():
    """Point ids come back as point metadata outside the payload, so the
    with_payload projection cannot suppress them — the scope must be
    refused, never emitted leaky."""
    with pytest.raises(AccessDenied, match="id"):
        _connector().apply_access_policy(
            ARTICLES, _policy(deny_columns=frozenset({"id"})), FIELDS
        )


def test_non_json_row_filter_is_refused_not_dropped():
    with pytest.raises(AccessDenied, match="not valid JSON"):
        _connector().apply_access_policy(
            ARTICLES, _policy(row_filters=("tenant_id = 't1'",)), FIELDS
        )


def test_non_qdrant_condition_is_refused():
    """A syntactically-valid JSON object that is not a Qdrant filter
    condition (an inexpressible policy shape) is refused loudly."""
    with pytest.raises(AccessDenied, match="valid Qdrant filter condition"):
        _connector().apply_access_policy(
            ARTICLES, _policy(row_filters=('{"sql": "tenant = 1"}',)), FIELDS
        )


def test_subject_placeholder_binds_structurally():
    scope = _connector().apply_access_policy(
        ARTICLES,
        _policy(row_filters=('{"key": "tenant_id", "match": {"value": ":subject"}}',)),
        FIELDS,
        subject="tenant-42",
    )
    assert scope["filter"] == [
        {"key": "tenant_id", "match": {"value": "tenant-42"}}
    ]


def test_templated_filter_without_subject_is_refused():
    with pytest.raises(AccessDenied):
        _connector().apply_access_policy(
            ARTICLES,
            _policy(row_filters=('{"key": "tenant_id", "match": {"value": ":subject"}}',)),
            FIELDS,
        )


# --- Scoped execution (execute_scoped) ---


def _scope(**kwargs):
    scope = {
        "filter": [{"key": "tenant_id", "match": {"value": "t1"}}],
        "payload_includes": ["title", "tenant_id"],
    }
    scope.update(kwargs)
    return {"articles": scope}


COSINE_INFO = collection_info(
    models.VectorParams(size=2, distance=models.Distance.COSINE)
)


def test_policy_condition_is_merged_into_the_must_clause():
    """The load-bearing merge: the user's own must clause survives AND the
    policy condition is appended — both reach the server in filter.must."""
    fake = FakeQdrantClient(
        infos={"articles": COSINE_INFO},
        query_points_result=[scored_point(1, 0.9, {"title": "a"})],
    )
    conn = _connector(fake)
    _run(conn.execute_scoped(
        {
            "op": "search", "collection": "articles", "vector": [0.1, 0.2],
            "filter": {"must": [{"key": "lang", "match": {"value": "en"}}]},
        },
        _scope(),
    ))
    sent = fake.last_call("query_points")["query_filter"]
    assert isinstance(sent, models.Filter)
    keys = [c.key for c in sent.must]
    assert keys == ["lang", "tenant_id"]  # user clause kept, policy AND-ed
    assert sent.must[1].match.value == "t1"


def test_scope_forces_the_payload_projection():
    fake = FakeQdrantClient(
        infos={"articles": COSINE_INFO},
        query_points_result=[],
    )
    conn = _connector(fake)
    _run(conn.execute_scoped(
        {
            "op": "search", "collection": "articles", "vector": [0.1, 0.2],
            "with_payload": True,  # caller asks for everything
        },
        _scope(),
    ))
    # Overridden, never merged: only the policy-visible fields.
    assert fake.last_call("query_points")["with_payload"] == ["title", "tenant_id"]


def test_scroll_and_count_get_the_same_must_merge():
    fake = FakeQdrantClient(scroll_result=([record(1, {"title": "a"})], None))
    conn = _connector(fake)
    _run(conn.execute_scoped(
        {"op": "scroll", "collection": "articles"}, _scope(),
    ))
    sent = fake.last_call("scroll")["scroll_filter"]
    assert [c.key for c in sent.must] == ["tenant_id"]

    fake2 = FakeQdrantClient(count_result=1)
    conn2 = _connector(fake2)
    _run(conn2.execute_scoped(
        {"op": "count", "collection": "articles"}, _scope(),
    ))
    sent2 = fake2.last_call("count")["count_filter"]
    assert [c.key for c in sent2.must] == ["tenant_id"]


def test_retrieve_is_refused_on_a_scoped_collection():
    """retrieve takes no filter, so the policy's row filter cannot apply —
    fail closed instead of returning unfiltered points by id."""
    conn = _connector()
    with pytest.raises(ValueError, match="retrieve"):
        _run(conn.execute_scoped(
            {"op": "retrieve", "collection": "articles", "ids": [1]}, _scope(),
        ))


def test_with_vectors_is_refused_on_a_scoped_collection():
    conn = _connector()
    with pytest.raises(ValueError, match="with_vectors"):
        _run(conn.execute_scoped(
            {
                "op": "search", "collection": "articles",
                "vector": [0.1, 0.2], "with_vectors": True,
            },
            _scope(),
        ))


def test_unscoped_collection_runs_the_plain_path():
    fake = FakeQdrantClient(scroll_result=([], None))
    conn = _connector(fake)
    _run(conn.execute_scoped(
        {"op": "scroll", "collection": "other"}, _scope(),
    ))
    assert fake.last_call("scroll")["scroll_filter"] is None


def test_malformed_scope_is_refused():
    conn = _connector()
    with pytest.raises(ValueError, match="malformed scope"):
        _run(conn.execute_scoped(
            {"op": "scroll", "collection": "articles"},
            {"articles": {"filter": "not-a-list", "payload_includes": []}},
        ))
