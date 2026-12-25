"""Governed search by meaning on Weaviate, against the recording fake client.

The fake returns canned objects, so nothing here proves Weaviate can rank — it
can, that is what it is for. What these prove is that the policy is part of the
request the server receives: the row filter is compiled into the query's own
filter, the visible properties become the return projection, and vectors are
never asked for at all.

The last of those is easy to miss and expensive to get wrong. A property
projection has no power over a vector, so a governed read that asked for
``include_vector`` would hand back the one thing the mask cannot touch.

What these pin, in order of how much they matter:

* a denied or masked embedding refuses the whole search;
* the row filter reaches the server as a compiled Weaviate filter, so hidden
  objects are never ranked and never counted against the requested k;
* a filter shape Weaviate cannot express refuses the search instead of running
  it unfiltered;
* the score is labelled a distance — ``near_vector`` reads the object's
  distance, so smaller is nearer even on a cosine collection.
"""

from __future__ import annotations

import asyncio

import pytest

from datalic_db_core import (
    AccessDenied,
    AccessPolicy,
    MaskStyle,
    ObjectPolicy,
    ObjectRef,
    Permission,
    RESULT_MODE,
    RESULT_RANKED,
    SCORE_COLUMN,
    SEARCH_VECTOR,
    SupportsVectorSearch,
    VECTOR_NATIVE,
)

from datalic_weaviate.vector_search import SCORE_KIND, SCORE_KIND_DISTANCE

from tests.fake_client import (
    FakeWeaviateClient,
    collection_config,
    make_connector,
    named_vector,
    obj,
)


ARTICLES = ObjectRef(database="weaviate", name="Articles")

#: How the collection is described above the driver: the object uuid, two
#: declared properties, and the single legacy-named embedding.
FIELDS = ["id", "title", "tenant_id", "vector"]

QUERY = [0.1, 0.2]

TENANT_FILTER = '{"path": "tenant_id", "op": "eq", "value": "t1"}'


def _run(coro):
    return asyncio.new_event_loop().run_until_complete(coro)


def _fake(objects=None) -> FakeWeaviateClient:
    fake = FakeWeaviateClient()
    fake.add_collection(
        "Articles",
        config=collection_config(vector_config={"default": named_vector()}),
        query_objects=(
            objects if objects is not None
            else [obj(
                "ffffffff-ffff-ffff-ffff-ffffffffffff",
                {"title": "a", "tenant_id": "t1"},
                distance=0.1,
            )]
        ),
    )
    return fake


def _connector(fake=None):
    return make_connector(fake or _fake())


def _policy(*, permission: Permission = Permission.READ, **kwargs) -> AccessPolicy:
    return AccessPolicy(
        objects={ARTICLES: ObjectPolicy(permission=permission, **kwargs)}
    )


def _search(connector, policy, **kwargs):
    return _run(
        connector.search_vector(ARTICLES, QUERY, policy, FIELDS, "vector", **kwargs)
    )


# --- the capability, and the raw path it sits beside ---------------------------------


def test_the_raw_typed_vector_search_still_satisfies_its_protocol():
    """The governed path is an addition, not a replacement. A consumer gating on
    the raw protocol must keep working, or every caller of it breaks at once."""
    assert isinstance(_connector(), SupportsVectorSearch)


def test_the_driver_declares_that_it_searches_by_meaning_natively():
    assert _connector().VECTOR_SEARCH_MODE == VECTOR_NATIVE


# --- refusals that protect the embedding itself ---------------------------------------


def test_a_denied_embedding_field_refuses_the_search():
    """Ranking objects by their distance in a vector the caller may not read
    still tells them what is in it — the ordering is the information."""
    fake = _fake()
    with pytest.raises(AccessDenied):
        _search(_connector(fake), _policy(deny_columns=frozenset({"vector"})))
    assert not any(name == "near_vector" for name, _ in fake.calls)


def test_a_masked_embedding_field_refuses_the_search():
    """Either the values are real and the mask did nothing, or they are
    transformed and the distances are noise presented as relevance."""
    with pytest.raises(AccessDenied):
        _search(_connector(), _policy(mask_columns={"vector": MaskStyle.REDACT}))


def test_a_denied_object_is_refused_before_any_search_runs():
    """A search is a read. It cannot become a way around a policy just because
    it is a different verb."""
    fake = _fake()
    with pytest.raises(AccessDenied):
        _search(_connector(fake), _policy(permission=Permission.NONE))
    assert not any(name == "near_vector" for name, _ in fake.calls)


def test_a_policy_hiding_the_object_uuid_refuses_the_search():
    """Weaviate returns the uuid outside the properties, where the projection
    has no power over it. Half-enforcing would hand back the value the policy
    hides."""
    with pytest.raises(AccessDenied, match="id"):
        _search(_connector(), _policy(deny_columns=frozenset({"id"})))


# --- governance of what the server is asked for --------------------------------------


def test_a_denied_property_is_never_named_in_the_return_projection():
    """An inclusion list means a hidden property is never serialised by the
    server at all — it does not travel and then get dropped here."""
    fake = _fake()
    _search(_connector(fake), _policy(deny_columns=frozenset({"tenant_id"})))
    assert fake.last_call("near_vector")["return_properties"] == ["title"]


def test_a_denied_property_is_absent_from_every_result_row():
    fake = _fake(objects=[obj("ffffffff-ffff-ffff-ffff-ffffffffffff",
                             {"title": "a"}, distance=0.1)])
    response = _search(_connector(fake), _policy(deny_columns=frozenset({"tenant_id"})))
    assert response.rows
    assert all("tenant_id" not in row for row in response.rows)


def test_the_search_never_asks_for_the_vectors_back():
    """A property projection cannot mask a vector, so a governed read that asked
    for one would return the single thing the mask has no power over."""
    fake = _fake()
    _search(_connector(fake), _policy())
    assert fake.last_call("near_vector")["include_vector"] is False


def test_a_row_filter_is_compiled_into_the_engines_own_filter():
    """Inside the query, not after it: Weaviate ranks and then truncates to the
    limit, so a filter applied to the returned objects would quietly return
    fewer rows than asked for while the objects the caller was entitled to sat
    just outside the k."""
    fake = _fake()
    _search(_connector(fake), _policy(row_filters=(TENANT_FILTER,)))
    compiled = fake.last_call("near_vector")["filters"]
    assert compiled is not None
    assert "tenant_id" in repr(compiled)


def test_a_filter_shape_weaviate_cannot_express_refuses_the_search():
    """A row filter is a leaf or an all/any composite. Something that is not one
    cannot be compiled, and dropping it would run the search unfiltered — the
    one outcome worse than refusing."""
    fake = _fake()
    with pytest.raises(AccessDenied):
        _search(_connector(fake), _policy(row_filters=("tenant_id = 't1'",)))
    assert not any(name == "near_vector" for name, _ in fake.calls)


def test_a_filter_that_is_json_but_not_a_weaviate_filter_refuses_the_search():
    fake = _fake()
    with pytest.raises(AccessDenied):
        _search(_connector(fake), _policy(row_filters=('{"nonsense": true}',)))
    assert not any(name == "near_vector" for name, _ in fake.calls)


def test_the_subject_is_bound_into_a_templated_filter():
    """The tenant value comes from the verified caller identity, never from
    model-generated input, and is substituted as a value rather than into the
    text of the filter."""
    fake = _fake()
    _search(
        _connector(fake),
        _policy(row_filters=('{"path": "tenant_id", "op": "eq", "value": ":subject"}',)),
        subject="t-42",
    )
    compiled = fake.last_call("near_vector")["filters"]
    assert "t-42" in repr(compiled)


def test_a_templated_filter_with_no_subject_refuses_the_search():
    fake = _fake()
    with pytest.raises(AccessDenied):
        _search(
            _connector(fake),
            _policy(row_filters=(
                '{"path": "tenant_id", "op": "eq", "value": ":subject"}',
            )),
        )
    assert not any(name == "near_vector" for name, _ in fake.calls)


# --- the shape of the request ------------------------------------------------------------


def test_the_requested_row_count_is_clamped_before_it_reaches_the_engine():
    """An unbounded search is a full collection read wearing a search's
    clothes."""
    fake = _fake()
    _search(_connector(fake), _policy(), top_k=10_000)
    assert fake.last_call("near_vector")["limit"] == 200


def test_a_vector_holding_something_that_is_not_a_number_is_refused():
    """Checked before anything is composed, so the failure names the vector
    rather than whatever the engine made of a bad element."""
    with pytest.raises(ValueError, match="holds numbers"):
        _run(
            _connector().search_vector(
                ARTICLES, [0.1, "zero"], _policy(), FIELDS, "vector"
            )
        )


def test_a_named_embedding_is_searched_by_name():
    """A collection can carry several embeddings. Searching a different one than
    the caller named would return confident, wrong rankings."""
    fake = _fake()
    _run(
        _connector(fake).search_vector(
            ARTICLES, QUERY, _policy(), ["id", "title", "body"], "body"
        )
    )
    assert fake.last_call("near_vector")["target_vector"] == "body"


# --- honesty about what came back ----------------------------------------------------------


def test_the_result_says_it_is_ranked_by_meaning():
    response = _search(_connector(), _policy())
    assert response.native_metadata[RESULT_MODE] == SEARCH_VECTOR
    assert response.native_metadata[RESULT_RANKED] is True


def test_the_result_says_its_score_is_a_distance_even_on_a_cosine_collection():
    """Weaviate also reports a similarity-shaped certainty, and near_vector does
    not use it — it reads the object's distance. Calling this a similarity
    because the metric is cosine would make a consumer sort it descending and
    put the least relevant objects on top with no way to notice."""
    response = _search(_connector(), _policy())
    assert response.native_metadata[SCORE_KIND] == SCORE_KIND_DISTANCE
    assert response.rows[0][SCORE_COLUMN] == 0.1
