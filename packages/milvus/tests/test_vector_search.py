"""Governed search by meaning on Milvus, against the in-memory fake client.

The fake ranks by squared L2 over four-dimensional vectors and records every
call, so each expectation below is either read off the fixture or read off the
exact request the server was handed. What matters is not that Milvus can find a
near vector — that is what it is for — but that the policy is inside the
request rather than tidied up afterwards.

What these pin, in order of how much they matter:

* a denied or masked vector field refuses the whole search;
* the row filter reaches the server as a compiled boolean expression, so hidden
  entities are never ranked and never counted against the requested k;
* a filter shape the expression grammar cannot express refuses the search
  instead of running it unfiltered;
* a partition-grain grant confines the search to the granted partitions;
* the score is labelled from the vector index's own metric — a similarity on
  COSINE, a distance on L2 — never assumed.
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

from datalic_milvus.vector_search import SCORE_KIND

from tests.conftest import make_articles, make_connector


COLLECTION = ObjectRef(database="default", name="articles", schema=None)
COLUMNS = ["article_id", "title", "topic", "year", "featured", "embedding"]

#: Points at the first fixture record, and near the third.
ABOUT_STORAGE = [1.0, 0.0, 0.0, 0.0]


def _run(coro):
    return asyncio.new_event_loop().run_until_complete(coro)


def _connector(metric: str = "COSINE", partitions=None):
    return make_connector([make_articles(metric=metric, partitions=partitions)])


def _policy(grant: ObjectPolicy | None = None, extra_objects=None) -> AccessPolicy:
    objects = {COLLECTION: grant or ObjectPolicy(permission=Permission.READ)}
    objects.update(extra_objects or {})
    return AccessPolicy(objects=objects)


def _grant(**kwargs) -> ObjectPolicy:
    kwargs.setdefault("permission", Permission.READ)
    return ObjectPolicy(**kwargs)


def _search(connector, policy, **kwargs):
    return _run(
        connector.search_vector(
            COLLECTION, ABOUT_STORAGE, policy, COLUMNS, "embedding", **kwargs
        )
    )


def _last_search(connector) -> dict:
    for name, kwargs in reversed(connector._client.calls):
        if name == "search":
            return kwargs
    raise AssertionError(f"no search call; calls: {connector._client.calls}")


def _searched(connector) -> bool:
    return any(name == "search" for name, _ in connector._client.calls)


# --- the capability, and the raw path it sits beside ---------------------------------


def test_the_raw_typed_vector_search_still_satisfies_its_protocol():
    """The governed path is an addition, not a replacement. A consumer gating on
    the raw protocol must keep working, or every caller of it breaks at once."""
    assert isinstance(_connector(), SupportsVectorSearch)


def test_the_driver_declares_that_it_searches_by_meaning_natively():
    assert _connector().VECTOR_SEARCH_MODE == VECTOR_NATIVE


# --- refusals that protect the embedding itself ---------------------------------------


def test_a_denied_embedding_field_refuses_the_search():
    """Ranking entities by their distance in a field the caller may not read
    still tells them what is in it — the ordering is the information."""
    connector = _connector()
    with pytest.raises(AccessDenied):
        _search(connector, _policy(_grant(deny_columns=frozenset({"embedding"}))))
    assert not _searched(connector)


def test_a_masked_embedding_field_refuses_the_search():
    """Either the values are real and the mask did nothing, or they are
    transformed and the distances are noise presented as relevance."""
    connector = _connector()
    with pytest.raises(AccessDenied):
        _search(connector, _policy(_grant(mask_columns={"embedding": MaskStyle.REDACT})))
    assert not _searched(connector)


def test_a_denied_object_is_refused_before_any_search_runs():
    """A search is a read. It cannot become a way around a policy just because
    it is a different verb."""
    connector = _connector()
    with pytest.raises(AccessDenied):
        _search(connector, _policy(ObjectPolicy(permission=Permission.NONE)))
    assert not _searched(connector)


# --- governance of what the server is asked for --------------------------------------


def test_a_denied_field_is_never_named_in_the_output_projection():
    """An inclusion list means a hidden field is never serialised by the server
    at all — it does not travel and then get dropped here."""
    connector = _connector()
    _search(connector, _policy(_grant(deny_columns=frozenset({"topic"}))))
    assert "topic" not in _last_search(connector)["output_fields"]


def test_a_denied_field_is_absent_from_every_result_row():
    connector = _connector()
    response = _search(connector, _policy(_grant(deny_columns=frozenset({"topic"}))))
    assert response.rows
    assert all("topic" not in row for row in response.rows)


def test_the_search_never_asks_for_the_vector_field_back():
    """Raw embeddings are not maskable content: the policy has no way to say
    "this caller may read the vectors", so a governed read never asks."""
    connector = _connector()
    _search(connector, _policy())
    assert "embedding" not in _last_search(connector)["output_fields"]


def test_the_primary_key_is_dropped_when_the_policy_hides_it():
    """Milvus returns the pk with every hit whether or not it was projected, so
    the server cannot suppress a key it does not know it is sending."""
    connector = _connector()
    response = _search(connector, _policy(_grant(deny_columns=frozenset({"article_id"}))))
    assert response.rows
    assert all("id" not in row for row in response.rows)


def test_a_row_filter_is_compiled_into_the_engines_own_expression():
    """Inside the search, not after it: Milvus ranks and then truncates to the
    limit, so a filter applied to the returned hits would quietly return fewer
    rows than asked for while the rows the caller was entitled to sat just
    outside the k."""
    connector = _connector()
    _search(connector, _policy(_grant(row_filters=('{"topic": {"$eq": "storage"}}',))))
    assert _last_search(connector)["filter"] == 'topic == "storage"'


def test_a_filter_shape_the_expression_grammar_cannot_express_refuses_the_search():
    """A row filter is a structured filter dict. Something that is not one
    cannot be compiled, and dropping it would run the search unfiltered — the
    one outcome worse than refusing."""
    connector = _connector()
    with pytest.raises(AccessDenied):
        _search(connector, _policy(_grant(row_filters=("topic = 'storage'",))))
    assert not _searched(connector)


def test_a_filter_that_is_json_but_not_a_filter_dict_refuses_the_search():
    connector = _connector()
    with pytest.raises(AccessDenied):
        _search(connector, _policy(_grant(row_filters=('{"topic": {"$nope": 1}}',))))
    assert not _searched(connector)


def test_the_subject_is_bound_into_a_templated_filter():
    """The tenant value comes from the verified caller identity, never from
    model-generated input, and is substituted as a value that still passes
    through the escaping compiler."""
    connector = _connector()
    _search(
        connector,
        _policy(_grant(row_filters=('{"topic": {"$eq": ":subject"}}',))),
        subject="storage",
    )
    assert _last_search(connector)["filter"] == 'topic == "storage"'


def test_a_templated_filter_with_no_subject_refuses_the_search():
    connector = _connector()
    with pytest.raises(AccessDenied):
        _search(connector, _policy(_grant(row_filters=('{"topic": {"$eq": ":subject"}}',))))
    assert not _searched(connector)


def test_a_partition_grant_confines_the_search_to_the_granted_partitions():
    """A partition is a grain the policy can address, so a search must not
    reach one a read could not."""
    connector = _connector()
    _search(
        connector,
        _policy(
            extra_objects={
                ObjectRef(database="default", schema="articles", name="archive"):
                    ObjectPolicy(permission=Permission.READ),
                ObjectRef(database="default", schema="articles", name="staging"):
                    ObjectPolicy(permission=Permission.NONE),
            },
        ),
    )
    assert _last_search(connector)["partition_names"] == ["archive"]


# --- the shape of the request ------------------------------------------------------------


def test_the_requested_row_count_is_clamped_before_it_reaches_the_engine():
    """An unbounded search is a full collection read wearing a search's
    clothes."""
    connector = _connector()
    _search(connector, _policy(), top_k=10_000)
    assert _last_search(connector)["limit"] == 200


def test_the_named_vector_field_is_the_one_searched():
    connector = _connector()
    _search(connector, _policy())
    assert _last_search(connector)["anns_field"] == "embedding"


def test_a_vector_field_the_collection_does_not_have_is_refused():
    """Searching a different field than the caller named would return
    confident, wrong rankings."""
    connector = _connector()
    with pytest.raises(Exception) as excinfo:
        _run(
            connector.search_vector(
                COLLECTION, ABOUT_STORAGE, _policy(),
                COLUMNS + ["thumbnail"], "thumbnail",
            )
        )
    assert "no vector field" in str(excinfo.value)


def test_a_vector_holding_something_that_is_not_a_number_is_refused():
    """Checked before anything is composed, so the failure names the vector
    rather than whatever the engine made of a bad element."""
    connector = _connector()
    with pytest.raises(ValueError, match="holds numbers"):
        _run(
            connector.search_vector(
                COLLECTION, [1.0, "zero", 0.0, 0.0], _policy(), COLUMNS, "embedding"
            )
        )


# --- honesty about what came back ----------------------------------------------------------


def test_the_result_says_it_is_ranked_by_meaning():
    response = _search(_connector(), _policy())
    assert response.native_metadata[RESULT_MODE] == SEARCH_VECTOR
    assert response.native_metadata[RESULT_RANKED] is True


def test_the_result_says_its_score_is_a_similarity_on_a_cosine_index():
    """COSINE and IP indexes return a similarity: bigger is nearer, the
    opposite of the distance an L2 index returns through the same driver."""
    response = _search(_connector(metric="COSINE"), _policy())
    assert response.native_metadata[SCORE_KIND] == "similarity"
    assert response.rows
    assert SCORE_COLUMN in response.rows[0]


def test_the_result_says_its_score_is_a_distance_on_an_l2_index():
    """Read off the index's configured metric rather than assumed — the same
    driver returns both kinds depending on how the index was built. A consumer
    sorting the wrong way puts the least relevant rows on top with no way to
    notice."""
    response = _search(_connector(metric="L2"), _policy())
    assert response.native_metadata[SCORE_KIND] == "distance"
