"""Governed hybrid search on Weaviate, against the recording fake client.

The fake returns canned objects, so nothing here proves Weaviate can blend BM25
and vector scores — it can, that is what the query type is for. What these prove
is that the policy is part of the request the server receives, and that the
blend really is one request.

What they pin, in order of how much they matter:

* a denied or masked embedding refuses the whole search, and so does a denied
  object;
* the properties the words are matched against are named explicitly, so the
  engine's default — every text property in the collection — never quietly
  searches what the policy withheld;
* the row filter is compiled into the query's own filter, so hidden objects are
  never ranked and never counted against the requested k;
* exactly one query reaches the engine, which is the entire reason to use a
  native hybrid rather than fusing two searches above the driver;
* the score is labelled a blend, which matters more here than elsewhere because
  this engine's *vector* path reports a distance, where smaller is nearer.
"""

from __future__ import annotations

import asyncio

import pytest

from datalic_db_core import (
    AccessDenied,
    AccessPolicy,
    HYBRID_NATIVE,
    MaskStyle,
    ObjectPolicy,
    ObjectRef,
    Permission,
    RESULT_MODE,
    RESULT_RANKED,
    SCORE_COLUMN,
    SEARCH_HYBRID_NATIVE,
)

from datalic_weaviate.hybrid_search import SCORE_KIND_HYBRID
from datalic_weaviate.vector_search import SCORE_KIND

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

WORDS = "late delivery"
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
                score=0.83,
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
        connector.search_hybrid(
            ARTICLES, WORDS, QUERY, policy, FIELDS, "vector", **kwargs
        )
    )


# --- the capability ---------------------------------------------------------------------


def test_the_driver_declares_that_it_blends_words_and_meaning_natively():
    """Hybrid is a first-class query type on every Weaviate, so this is a fact
    about the engine rather than about one deployment — a plain declaration, not
    a per-connection detection."""
    assert _connector().HYBRID_SEARCH_MODE == HYBRID_NATIVE


# --- one query, which is the whole point ------------------------------------------------


def test_one_query_reaches_the_engine_and_it_is_the_hybrid_one():
    """Paying for a BM25 search and a vector search and fusing them above would
    be strictly worse than the query this engine already does well. A
    composition that sent two would be the fused path wearing the native path's
    label."""
    fake = _fake()
    _search(_connector(fake), _policy())
    searches = [name for name, _ in fake.calls if name in
                ("hybrid", "bm25", "near_vector")]
    assert searches == ["hybrid"]


def test_the_single_query_carries_both_the_words_and_the_vector():
    fake = _fake()
    _search(_connector(fake), _policy())
    call = fake.last_call("hybrid")
    assert call["query"] == WORDS
    assert call["vector"] == [0.1, 0.2]


def test_the_blend_sits_at_the_balanced_middle():
    """The two ends of the alpha range are the other two search methods, and
    each of those reports itself honestly. A hybrid search with alpha turned to
    0 would report a hybrid ranking while being a keyword one."""
    fake = _fake()
    _search(_connector(fake), _policy())
    assert fake.last_call("hybrid")["alpha"] == 0.5


# --- governance -----------------------------------------------------------------------


def test_a_masked_property_is_never_matched_against():
    """Matching the words against a value the caller may not see recovers it one
    yes-or-no answer at a time, and a vector clause sitting next to it changes
    nothing about that.

    This dialect renders no mask style at all — Weaviate returns properties as
    stored, with no projection stage that could transform one — so the refusal
    arrives one step earlier than on a SQL engine: the whole read is refused
    rather than the property being dropped from the matched set. Either way the
    value is never matched against, which is the guarantee."""
    fake = _fake()
    with pytest.raises(AccessDenied):
        _search(_connector(fake), _policy(mask_columns={"tenant_id": MaskStyle.REDACT}))
    assert not any(name == "hybrid" for name, _ in fake.calls)


def test_a_denied_property_is_never_matched_against():
    """The other half of the same rule: a property the policy takes away is not
    in the list the words are matched against, so it cannot be recovered by
    asking whether it contains 'a', then 'b'."""
    fake = _fake()
    _search(_connector(fake), _policy(deny_columns=frozenset({"tenant_id"})))
    assert fake.last_call("hybrid")["query_properties"] == ["title"]


def test_the_matched_properties_are_always_named_explicitly():
    """Weaviate's default is every text property in the collection, so leaving
    the list off would quietly match the question against exactly the properties
    a policy withheld."""
    fake = _fake()
    _search(_connector(fake), _policy())
    assert fake.last_call("hybrid")["query_properties"] == ["title", "tenant_id"]


def test_a_caller_named_property_narrows_what_the_words_match():
    """A caller may search fewer properties than the policy allows; it may never
    search more."""
    fake = _fake()
    _search(_connector(fake), _policy(), columns=["title"])
    assert fake.last_call("hybrid")["query_properties"] == ["title"]


def test_a_policy_leaving_no_text_property_refuses_rather_than_matching_everything():
    """An empty list is not 'match nothing' here — it falls back to every text
    property in the collection."""
    fake = _fake()
    with pytest.raises(AccessDenied, match="every text property"):
        _run(
            _connector(fake).search_hybrid(
                ARTICLES, WORDS, QUERY,
                _policy(deny_columns=frozenset({"title"})),
                ["title", "vector"], "vector",
            )
        )
    assert not any(name == "hybrid" for name, _ in fake.calls)


def test_a_denied_embedding_refuses_the_whole_search():
    """Ranking objects by their distance in a vector the caller may not read
    still tells them what is in it — the ordering is the information."""
    fake = _fake()
    with pytest.raises(AccessDenied):
        _search(_connector(fake), _policy(deny_columns=frozenset({"vector"})))
    assert not any(name == "hybrid" for name, _ in fake.calls)


def test_a_masked_embedding_refuses_the_whole_search():
    """Either the values are real and the mask did nothing, or they are
    transformed and the distances are noise presented as relevance."""
    fake = _fake()
    with pytest.raises(AccessDenied):
        _search(_connector(fake), _policy(mask_columns={"vector": MaskStyle.REDACT}))
    assert not any(name == "hybrid" for name, _ in fake.calls)


def test_a_denied_object_is_refused_before_any_search_runs():
    """A search is a read. It cannot become a way around a policy just because
    it is a different verb."""
    fake = _fake()
    with pytest.raises(AccessDenied):
        _search(_connector(fake), _policy(permission=Permission.NONE))
    assert not any(name == "hybrid" for name, _ in fake.calls)


def test_a_policy_hiding_the_object_uuid_refuses_the_search():
    """Weaviate returns the uuid outside the properties, where the projection
    has no power over it. Half-enforcing would hand back the value the policy
    hides."""
    fake = _fake()
    with pytest.raises(AccessDenied, match="id"):
        _search(_connector(fake), _policy(deny_columns=frozenset({"id"})))


def test_a_denied_property_is_never_named_in_the_return_projection():
    """An inclusion list means a hidden property is never serialised by the
    server at all — it does not travel and then get dropped here."""
    fake = _fake()
    _search(_connector(fake), _policy(deny_columns=frozenset({"tenant_id"})))
    assert fake.last_call("hybrid")["return_properties"] == ["title"]


def test_the_search_never_asks_for_the_vectors_back():
    """A property projection cannot mask a vector, so a governed read that asked
    for one would return the single thing the mask has no power over."""
    fake = _fake()
    _search(_connector(fake), _policy())
    assert fake.last_call("hybrid")["include_vector"] is False


def test_the_row_filter_is_compiled_into_the_engines_own_query():
    """Inside the query, not after it: Weaviate ranks and then truncates to the
    limit, so a filter applied to the returned objects would quietly return
    fewer rows than asked for while the objects the caller was entitled to sat
    just outside the k."""
    fake = _fake()
    _search(_connector(fake), _policy(row_filters=(TENANT_FILTER,)))
    compiled = fake.last_call("hybrid")["filters"]
    assert compiled is not None
    assert "tenant_id" in repr(compiled)


def test_a_filter_shape_weaviate_cannot_express_refuses_the_search():
    """Dropping it would run the search unfiltered — the one outcome worse than
    refusing."""
    fake = _fake()
    with pytest.raises(AccessDenied):
        _search(_connector(fake), _policy(row_filters=("tenant_id = 't1'",)))
    assert not any(name == "hybrid" for name, _ in fake.calls)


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
    assert "t-42" in repr(fake.last_call("hybrid")["filters"])


def test_a_templated_filter_with_no_subject_refuses_the_search():
    fake = _fake()
    with pytest.raises(AccessDenied):
        _search(
            _connector(fake),
            _policy(row_filters=(
                '{"path": "tenant_id", "op": "eq", "value": ":subject"}',
            )),
        )
    assert not any(name == "hybrid" for name, _ in fake.calls)


# --- the shape of the request ------------------------------------------------------------


def test_the_requested_row_count_is_clamped_before_it_reaches_the_engine():
    """An unbounded search is a full collection read wearing a search's
    clothes."""
    fake = _fake()
    _search(_connector(fake), _policy(), top_k=10_000)
    assert fake.last_call("hybrid")["limit"] == 200


def test_a_named_embedding_is_searched_by_name():
    """A collection can carry several embeddings. Blending against a different
    one than the caller named would return confident, wrong rankings."""
    fake = _fake()
    _run(
        _connector(fake).search_hybrid(
            ARTICLES, WORDS, QUERY, _policy(), ["id", "title", "body"], "body"
        )
    )
    assert fake.last_call("hybrid")["target_vector"] == "body"


def test_a_hybrid_search_with_no_words_is_refused_rather_than_run_as_a_vector_search():
    """Silently dropping the keyword half would return a vector search labelled
    as a hybrid one, and nothing downstream could tell."""
    with pytest.raises(ValueError, match="non-empty query string"):
        _run(
            _connector().search_hybrid(
                ARTICLES, "  ", QUERY, _policy(), FIELDS, "vector"
            )
        )


def test_a_vector_holding_something_that_is_not_a_number_is_refused():
    """Checked before anything is composed, so the failure names the vector
    rather than whatever the engine made of a bad element."""
    with pytest.raises(ValueError, match="holds numbers"):
        _run(
            _connector().search_hybrid(
                ARTICLES, WORDS, [0.1, "zero"], _policy(), FIELDS, "vector"
            )
        )


# --- honesty about what came back ----------------------------------------------------------


def test_the_result_says_the_engine_did_the_blending():
    """Reported separately from the fused case on purpose: the two cost
    different amounts and can order differently, and somebody debugging a
    surprising order needs to know which produced it."""
    response = _search(_connector(), _policy())
    assert response.native_metadata[RESULT_MODE] == SEARCH_HYBRID_NATIVE
    assert response.native_metadata[RESULT_RANKED] is True


def test_the_result_says_its_score_is_a_blend_where_bigger_is_better():
    """This engine's vector path reports a distance, where smaller is nearer. A
    consumer that carried that assumption across would sort a hybrid result
    exactly backwards."""
    response = _search(_connector(), _policy())
    assert response.native_metadata[SCORE_KIND] == SCORE_KIND_HYBRID
    assert response.rows[0][SCORE_COLUMN] == 0.83
