"""Governed search by meaning on Chroma, against the in-memory fake client.

The fake collection ranks by squared L2 over four-dimensional vectors, so every
expectation below can be read off the fixture rather than taken on trust. What
matters here is not that Chroma can find a near vector — it exists to do that —
but that the policy is part of the search rather than a tidy-up afterwards.

What these pin, in order of how much they matter:

* a denied or masked EMBEDDING field refuses the whole search, rather than
  ranking rows by something the caller may not read;
* the policy's row filter reaches the engine as a native ``where`` document, so
  hidden records are never ranked and never counted against the requested k;
* a filter shape this engine cannot express refuses the search instead of
  running it unfiltered;
* the score is labelled a distance, because smaller is nearer here and bigger is
  nearer on the engines that report a similarity.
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

from datalic_chroma.vector_search import SCORE_KIND, SCORE_KIND_DISTANCE

from tests.conftest import FakeCollection, make_connector


ARTICLES = ObjectRef(database="default_database", name="articles")

#: What the collection holds, as the caller above the driver knows it: the
#: record address, three metadata fields, the document, and the embedding.
FIELDS = ["id", "topic", "year", "featured", "document", "embedding"]

#: Points at the first fixture record ("a1"), and near the third ("a3").
ABOUT_STORAGE = [1.0, 0.0, 0.0, 0.0]


def _run(coro):
    return asyncio.run(coro)


def _policy(
    *,
    permission: Permission = Permission.READ,
    deny: frozenset[str] = frozenset(),
    masking: dict | None = None,
    row_filters: tuple[str, ...] = (),
) -> AccessPolicy:
    return AccessPolicy(
        objects={
            ARTICLES: ObjectPolicy(
                permission=permission,
                deny_columns=deny,
                mask_columns=masking or {},
                row_filters=row_filters,
            )
        }
    )


def _search(connector, policy, **kwargs):
    return _run(
        connector.search_vector(
            ARTICLES, ABOUT_STORAGE, policy, FIELDS, "embedding", **kwargs
        )
    )


# --- the capability, and the raw path it sits beside ---------------------------------


def test_the_raw_typed_vector_search_still_satisfies_its_protocol():
    """The governed path is an addition, not a replacement. A consumer gating on
    the raw protocol must keep working, or every caller of it breaks at once."""
    assert isinstance(make_connector(), SupportsVectorSearch)


def test_the_driver_declares_that_it_searches_by_meaning_natively():
    """Chroma has nothing else to be. There is no extension to load and no index
    to build, so the declaration carries no per-connection caveat."""
    assert make_connector().VECTOR_SEARCH_MODE == VECTOR_NATIVE


# --- refusals that protect the embedding itself ---------------------------------------


def test_a_denied_embedding_field_refuses_the_search():
    """Ranking rows by their distance in a field the caller may not read still
    tells them what is in it — the ordering is the information."""
    with pytest.raises(AccessDenied):
        _search(make_connector(), _policy(deny=frozenset({"embedding"})))


def test_a_masked_embedding_field_refuses_the_search():
    """Either the values are real and the mask did nothing, or they are
    transformed and the distances are noise presented as relevance."""
    with pytest.raises(AccessDenied):
        _search(make_connector(), _policy(masking={"embedding": MaskStyle.REDACT}))


def test_a_denied_object_is_refused_before_any_search_runs():
    """A search is a read. It cannot become a way around a policy just because
    it is a different verb."""
    collection = FakeCollection("articles")
    connector = make_connector([collection])
    with pytest.raises(AccessDenied):
        _search(connector, _policy(permission=Permission.NONE))
    assert collection.calls == [], "the engine should never have been asked"


def test_a_policy_hiding_the_record_id_refuses_the_search():
    """Chroma returns the record id with every hit, outside metadata, where a
    field list cannot suppress it. Half-enforcing would hand back the exact
    value the policy hides."""
    with pytest.raises(AccessDenied, match="id"):
        _search(make_connector(), _policy(deny=frozenset({"id"})))


# --- governance of what comes back -----------------------------------------------------


def test_a_denied_field_is_absent_from_every_result_row():
    connector = make_connector()
    response = _search(connector, _policy(deny=frozenset({"topic"})))
    assert response.rows
    assert all("topic" not in row for row in response.rows)


def test_the_embedding_itself_never_rides_back_in_a_row():
    """It is what the search matched on, not something the caller asked to read.
    A page of raw vectors floods whatever is reading the result."""
    response = _search(make_connector(), _policy())
    assert response.rows
    assert all("embedding" not in row for row in response.rows)


def test_a_row_filter_is_compiled_into_the_engines_own_filter():
    """Not applied to the results afterwards: a post-hoc filter over the top-k
    of an unfiltered search silently returns fewer rows than asked for, while
    the rows the caller was entitled to sat just outside the k."""
    fake = FakeCollection(
        "articles",
        records=[
            {"id": "a1", "embedding": [1.0, 0.0, 0.0, 0.0], "metadata": {"topic": "storage"}},
            {"id": "a2", "embedding": [0.99, 0.01, 0.0, 0.0], "metadata": {"topic": "indexing"}},
        ],
    )
    connector = make_connector([fake])
    response = _search(
        connector, _policy(row_filters=('{"topic": {"$eq": "storage"}}',))
    )
    _, kwargs = fake.calls[-1]
    assert kwargs["where"] == {"topic": {"$eq": "storage"}}
    # a2 is very nearly as close, and is gone because the engine never saw it.
    assert [row["id"] for row in response.rows] == ["a1"]


def test_a_filter_shape_chroma_cannot_express_refuses_the_search():
    """A Chroma where clause is a JSON object. Something that is not one cannot
    be enforced, and dropping it would run the search unfiltered — the one
    outcome worse than refusing."""
    collection = FakeCollection("articles")
    connector = make_connector([collection])
    with pytest.raises(AccessDenied):
        _search(connector, _policy(row_filters=("tenant_id = 'acme'",)))
    assert collection.calls == [], "the engine should never have been asked"


def test_the_subject_is_bound_into_a_templated_filter():
    """The tenant value comes from the verified caller identity, never from
    model-generated input, and is substituted as a value rather than into the
    text of the filter."""
    fake = FakeCollection(
        "articles",
        records=[
            {"id": "a1", "embedding": [1.0, 0.0, 0.0, 0.0], "metadata": {"tenant": "t-42"}},
            {"id": "a2", "embedding": [1.0, 0.0, 0.0, 0.0], "metadata": {"tenant": "t-99"}},
        ],
    )
    connector = make_connector([fake])
    response = _search(
        connector,
        _policy(row_filters=('{"tenant": {"$eq": ":subject"}}',)),
        subject="t-42",
    )
    _, kwargs = fake.calls[-1]
    assert kwargs["where"] == {"tenant": {"$eq": "t-42"}}
    assert [row["id"] for row in response.rows] == ["a1"]


def test_a_templated_filter_with_no_subject_refuses_the_search():
    collection = FakeCollection("articles")
    connector = make_connector([collection])
    with pytest.raises(AccessDenied):
        _search(connector, _policy(row_filters=('{"tenant": {"$eq": ":subject"}}',)))
    assert collection.calls == []


# --- the shape of the request ------------------------------------------------------------


def test_the_requested_row_count_is_clamped_before_it_reaches_the_engine():
    """An unbounded search is a full collection read wearing a search's
    clothes."""
    fake = FakeCollection("articles", records=[])
    connector = make_connector([fake])
    _search(connector, _policy(), top_k=10_000)
    _, kwargs = fake.calls[-1]
    assert kwargs["n_results"] == 200


def test_a_vector_holding_something_that_is_not_a_number_is_refused():
    """Checked before anything is composed, so the failure names the vector
    rather than whatever the engine made of a bad element."""
    connector = make_connector()
    with pytest.raises(ValueError, match="holds numbers"):
        _run(
            connector.search_vector(
                ARTICLES, [1.0, "zero", 0.0, 0.0], _policy(), FIELDS, "embedding"
            )
        )


# --- honesty about what came back ----------------------------------------------------------


def test_the_result_says_it_is_ranked_by_meaning():
    response = _search(make_connector(), _policy())
    assert response.native_metadata[RESULT_MODE] == SEARCH_VECTOR
    assert response.native_metadata[RESULT_RANKED] is True


def test_the_result_says_its_score_is_a_distance():
    """Chroma reports a distance under the collection's metric: smaller is
    nearer. Qdrant and Weaviate report similarity-shaped numbers for cosine,
    where bigger is nearer. A consumer sorting the wrong way puts the least
    relevant rows on top with no way to notice."""
    response = _search(make_connector(), _policy())
    assert response.native_metadata[SCORE_KIND] == SCORE_KIND_DISTANCE
    scores = [row[SCORE_COLUMN] for row in response.rows]
    assert scores == sorted(scores), "nearest first means ascending distance"
