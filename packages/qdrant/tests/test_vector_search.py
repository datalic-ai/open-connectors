"""Governed search by meaning on Qdrant, against the recording fake client.

The fake returns canned points, so nothing here proves Qdrant can rank — it
can, that is what it is for. What these prove is that the policy is part of the
request the engine receives: the row filter goes into the query's ``must`` list,
the visible fields go into the payload inclusion list, and vectors are never
asked for at all.

The last of those is easy to miss and expensive to get wrong. A payload
projection has no power over a vector, so a governed read that asked for
``with_vectors`` would hand back the one thing the mask cannot touch.

What these pin, in order of how much they matter:

* a denied or masked embedding refuses the whole search;
* the row filter reaches the engine as a native condition, so hidden points are
  never ranked and never counted against the requested k;
* a condition shape Qdrant cannot express refuses the search instead of running
  it unfiltered;
* the score is labelled from the collection's own metric — a similarity on
  cosine, a distance on euclid — never assumed.
"""

from __future__ import annotations

import asyncio

import pytest
from qdrant_client import models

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

from datalic_qdrant import QdrantConnector
from datalic_qdrant.vector_search import SCORE_KIND

from tests.fake_client import FakeQdrantClient, collection_info, scored_point


ARTICLES = ObjectRef(database="qdrant", name="articles")

#: How the collection is described above the driver: the point id, two payload
#: fields, and the single unnamed vector (surfaced as ``vector``).
FIELDS = ["id", "title", "tenant_id", "vector"]

QUERY = [0.1, 0.2]

TENANT_FILTER = '{"key": "tenant_id", "match": {"value": "t1"}}'


def _run(coro):
    return asyncio.new_event_loop().run_until_complete(coro)


def _fake(metric=models.Distance.COSINE, points=None) -> FakeQdrantClient:
    return FakeQdrantClient(
        infos={"articles": collection_info(
            models.VectorParams(size=2, distance=metric)
        )},
        query_points_result=(
            points if points is not None
            else [scored_point(1, 0.91, {"title": "a", "tenant_id": "t1"})]
        ),
    )


def _connector(fake=None) -> QdrantConnector:
    conn = QdrantConnector({"host": "localhost"})
    conn._client = fake or _fake()
    return conn


def _policy(
    *,
    permission: Permission = Permission.READ,
    **kwargs,
) -> AccessPolicy:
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
    """Ranking points by their distance in a vector the caller may not read
    still tells them what is in it — the ordering is the information."""
    fake = _fake()
    with pytest.raises(AccessDenied):
        _search(_connector(fake), _policy(deny_columns=frozenset({"vector"})))
    assert not any(name == "query_points" for name, _ in fake.calls)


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
    assert not any(name == "query_points" for name, _ in fake.calls)


def test_a_policy_hiding_the_point_id_refuses_the_search():
    """Qdrant returns the point id outside the payload, where the projection has
    no power over it. Half-enforcing would hand back the value the policy
    hides."""
    with pytest.raises(AccessDenied, match="id"):
        _search(_connector(), _policy(deny_columns=frozenset({"id"})))


# --- governance of what the engine is asked for --------------------------------------


def test_a_denied_field_is_never_named_in_the_payload_projection():
    """An inclusion list means a hidden field is never serialised by the server
    at all — it does not travel and then get dropped here."""
    fake = _fake()
    _search(_connector(fake), _policy(deny_columns=frozenset({"tenant_id"})))
    kwargs = fake.last_call("query_points")
    assert kwargs["with_payload"] == ["title"]


def test_a_denied_field_is_absent_from_every_result_row():
    fake = _fake(points=[scored_point(1, 0.91, {"title": "a"})])
    response = _search(_connector(fake), _policy(deny_columns=frozenset({"tenant_id"})))
    assert response.rows
    assert all("tenant_id" not in row for row in response.rows)


def test_the_search_never_asks_for_the_vectors_back():
    """A payload projection cannot mask a vector, so a governed read that asked
    for one would return the single thing the mask has no power over."""
    fake = _fake()
    _search(_connector(fake), _policy())
    assert fake.last_call("query_points")["with_vectors"] is False


def test_a_row_filter_is_compiled_into_the_engines_own_filter():
    """Inside the query, not after it: Qdrant ranks and then truncates to the
    limit, so a filter applied to the returned points would quietly return
    fewer rows than asked for while the rows the caller was entitled to sat
    just outside the k."""
    fake = _fake()
    _search(_connector(fake), _policy(row_filters=(TENANT_FILTER,)))
    query_filter = fake.last_call("query_points")["query_filter"]
    assert query_filter.must[0].key == "tenant_id"
    assert query_filter.must[0].match.value == "t1"


def test_a_filter_shape_qdrant_cannot_express_refuses_the_search():
    """A row filter is a Qdrant condition document. Something that is not one
    cannot be enforced, and dropping it would run the search unfiltered — the
    one outcome worse than refusing."""
    fake = _fake()
    with pytest.raises(AccessDenied):
        _search(_connector(fake), _policy(row_filters=("tenant_id = 't1'",)))
    assert not any(name == "query_points" for name, _ in fake.calls)


def test_a_condition_that_is_json_but_not_a_qdrant_condition_refuses_the_search():
    fake = _fake()
    with pytest.raises(AccessDenied):
        _search(_connector(fake), _policy(row_filters=('{"nonsense": true}',)))
    assert not any(name == "query_points" for name, _ in fake.calls)


def test_the_subject_is_bound_into_a_templated_filter():
    """The tenant value comes from the verified caller identity, never from
    model-generated input, and is substituted as a value rather than into the
    text of the filter."""
    fake = _fake()
    _search(
        _connector(fake),
        _policy(row_filters=('{"key": "tenant_id", "match": {"value": ":subject"}}',)),
        subject="t-42",
    )
    query_filter = fake.last_call("query_points")["query_filter"]
    assert query_filter.must[0].match.value == "t-42"


def test_a_templated_filter_with_no_subject_refuses_the_search():
    fake = _fake()
    with pytest.raises(AccessDenied):
        _search(
            _connector(fake),
            _policy(row_filters=('{"key": "tenant_id", "match": {"value": ":subject"}}',)),
        )
    assert not any(name == "query_points" for name, _ in fake.calls)


# --- the shape of the request ------------------------------------------------------------


def test_the_requested_row_count_is_clamped_before_it_reaches_the_engine():
    """An unbounded search is a full collection read wearing a search's
    clothes."""
    fake = _fake()
    _search(_connector(fake), _policy(), top_k=10_000)
    assert fake.last_call("query_points")["limit"] == 200


def test_a_vector_holding_something_that_is_not_a_number_is_refused():
    """Checked before anything is composed, so the failure names the vector
    rather than whatever the engine made of a bad element."""
    with pytest.raises(ValueError, match="holds numbers"):
        _run(
            _connector().search_vector(
                ARTICLES, [0.1, "zero"], _policy(), FIELDS, "vector"
            )
        )


def test_a_named_vector_selects_that_embedding_rather_than_the_default():
    """A collection can carry several embeddings with different metrics.
    Searching a different one than the caller named would return confident,
    wrong rankings."""
    fake = FakeQdrantClient(
        infos={"articles": collection_info({
            "text": models.VectorParams(size=2, distance=models.Distance.COSINE),
            "img": models.VectorParams(size=2, distance=models.Distance.EUCLID),
        })},
        query_points_result=[scored_point(1, 3.2, {"title": "a"})],
    )
    response = _run(
        _connector(fake).search_vector(
            ARTICLES, QUERY, _policy(), ["id", "title", "text", "img"], "img"
        )
    )
    assert fake.last_call("query_points")["using"] == "img"
    assert response.native_metadata[SCORE_KIND] == "distance"


# --- honesty about what came back ----------------------------------------------------------


def test_the_result_says_it_is_ranked_by_meaning():
    response = _search(_connector(), _policy())
    assert response.native_metadata[RESULT_MODE] == SEARCH_VECTOR
    assert response.native_metadata[RESULT_RANKED] is True


def test_the_result_says_its_score_is_a_similarity_on_a_cosine_collection():
    """Cosine and dot return a similarity: bigger is nearer, the opposite of
    the distance Chroma reports. A consumer sorting the wrong way puts the least
    relevant rows on top with no way to notice."""
    response = _search(_connector(_fake(models.Distance.COSINE)), _policy())
    assert response.native_metadata[SCORE_KIND] == "similarity"
    assert response.rows[0][SCORE_COLUMN] == 0.91


def test_the_result_says_its_score_is_a_distance_on_a_euclid_collection():
    """Read off the collection's configured metric rather than assumed — the
    same driver returns both kinds depending on how the collection was made."""
    response = _search(_connector(_fake(models.Distance.EUCLID)), _policy())
    assert response.native_metadata[SCORE_KIND] == "distance"
