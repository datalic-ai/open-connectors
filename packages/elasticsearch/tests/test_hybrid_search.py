"""Governed hybrid search on Elasticsearch, through reciprocal rank fusion.

No live cluster. :meth:`execute` is stubbed on the instance to capture the
composed search body, following the style of the other query-dispatch tests in
this package — and capturing is the point rather than a compromise. What is
worth pinning is what the driver *composes*: that one request carries both
halves, that the masked field is never matched against, that the row filter sits
inside both retrievers, that the fused score is labelled as a placement rather
than as a relevance figure. A live cluster would prove rank fusion works; it
would not prove any of that, because a passing search looks the same whether or
not the filter was there.
"""

from __future__ import annotations

import asyncio

import pytest

from datalic_db_core import (
    AccessDenied,
    AccessPolicy,
    HYBRID_FUSED,
    HYBRID_NATIVE,
    MaskStyle,
    ObjectPolicy,
    ObjectRef,
    Permission,
    QueryResponse,
    RESULT_MODE,
    RESULT_RANKED,
    SCORE_COLUMN,
    SEARCH_HYBRID_NATIVE,
    VectorSearchUnsupported,
)

from datalic_elasticsearch import ElasticsearchConnector
from datalic_elasticsearch.hybrid_search import SCORE_KIND_RANK_FUSION
from datalic_elasticsearch.vector_search import SCORE_KIND


# Elasticsearch has no logical schema — an index is a top-level name.
REVIEWS = ObjectRef(database="es-cluster", name="reviews")
FIELDS = ["_id", "body", "tenant", "ssn", "embedding"]
WORDS = "late delivery"
QUERY = [0.5, -0.25]


def _run(coro):
    return asyncio.new_event_loop().run_until_complete(coro)


class _Info:
    """The one cluster call the capability detection makes."""

    def __init__(self, version: str) -> None:
        self._version = version
        self.calls = 0

    async def info(self) -> dict:
        self.calls += 1
        return {"version": {"number": self._version}}


def _connector(
    *, version: str = "8.14.0", hits: list[dict] | None = None
) -> ElasticsearchConnector:
    """A connector that reports a cluster version and captures what it sends."""
    connector = ElasticsearchConnector({"host": "localhost"})
    connector._client = _Info(version)  # type: ignore[assignment]
    connector.sent: dict = {}  # type: ignore[attr-defined]
    connector.searches: list = []  # type: ignore[attr-defined]

    async def execute(query, max_rows=1000, **kwargs):
        connector.sent = query  # type: ignore[attr-defined]
        connector.searches.append(query)  # type: ignore[attr-defined]
        rows = [dict(h) for h in (hits or [])]
        return QueryResponse(
            columns=list(rows[0].keys()) if rows else [],
            rows=rows,
            row_count=len(rows),
            database_type="elasticsearch",
        )

    connector.execute = execute  # type: ignore[assignment]
    return connector


def _policy(
    *,
    deny: tuple[str, ...] = (),
    masking: dict | None = None,
    row_filters: tuple[str, ...] = (),
    permission: Permission = Permission.READ,
) -> AccessPolicy:
    return AccessPolicy(
        objects={
            REVIEWS: ObjectPolicy(
                permission=permission,
                deny_columns=frozenset(deny),
                mask_columns=masking or {},
                row_filters=row_filters,
            )
        },
        default_permission=Permission.NONE,
    )


def _compose(connector, policy, **kwargs) -> dict:
    """Run the search and return the search body it sent."""
    _run(
        connector.search_hybrid(
            REVIEWS, WORDS, QUERY, policy, FIELDS, "embedding", **kwargs
        )
    )
    return connector.sent


def _rrf(body: dict) -> dict:
    """The two retrievers, whichever spelling this cluster's version wanted."""
    if "retriever" in body:
        retrievers = body["retriever"]["rrf"]["retrievers"]
        return {
            "text": retrievers[0]["standard"]["query"],
            "knn": retrievers[1]["knn"],
        }
    return {"text": body["query"], "knn": body["knn"]}


# --- the capability is per cluster ---------------------------------------------------


def test_an_undetected_connection_reports_what_the_shared_table_already_says():
    """A control plane planning without a live connection should read one
    answer, not two."""
    assert _connector().HYBRID_SEARCH_MODE == HYBRID_NATIVE


def test_a_cluster_older_than_rank_fusion_reports_that_the_caller_must_fuse():
    """Below 8.8 there is no fusion primitive at all. Correcting the shared
    table downward costs the caller two searches and still answers; leaving the
    promise up produces a plan the connection cannot honour."""
    connector = _connector(version="8.6.2")
    _run(connector.detect_hybrid_search())
    assert connector.HYBRID_SEARCH_MODE == HYBRID_FUSED


def test_a_cluster_with_the_rank_block_reports_a_native_hybrid():
    connector = _connector(version="8.9.0")
    _run(connector.detect_hybrid_search())
    assert connector.HYBRID_SEARCH_MODE == HYBRID_NATIVE


def test_a_cluster_with_the_retriever_tree_reports_a_native_hybrid():
    connector = _connector(version="8.15.1")
    _run(connector.detect_hybrid_search())
    assert connector.HYBRID_SEARCH_MODE == HYBRID_NATIVE


def test_the_cluster_version_is_asked_for_once_and_remembered():
    """A round trip in front of every search buys nothing: a cluster does not
    change version under a live connection."""
    connector = _connector()
    _run(connector.detect_hybrid_search())
    _run(connector.detect_hybrid_search())
    assert connector._client.calls == 1


def test_the_one_version_call_also_answers_the_knn_question():
    """The knn capability is a fact about the same number. Paying for a second
    round trip to learn it again would be waste."""
    connector = _connector(version="8.14.0")
    _run(connector.detect_hybrid_search())
    _run(connector.detect_vector_search())
    assert connector._client.calls == 1


def test_a_build_qualifier_does_not_turn_a_readable_version_into_a_refusal():
    connector = _connector(version="8.14.0-SNAPSHOT")
    assert _run(connector.detect_hybrid_search()) == (8, 14)


def test_an_unreadable_cluster_version_refuses_rather_than_guessing():
    with pytest.raises(VectorSearchUnsupported, match="major.minor"):
        _run(_connector(version="").detect_hybrid_search())


def test_a_cluster_without_rank_fusion_refuses_before_composing_anything():
    """The refusal names the fallback that works, so the caller fuses above
    instead of hunting for a clause the server has never heard of."""
    with pytest.raises(VectorSearchUnsupported, match="no rank-fusion primitive"):
        _run(
            _connector(version="8.6.2").search_hybrid(
                REVIEWS, WORDS, QUERY, _policy(), FIELDS, "embedding"
            )
        )


# --- one query, which is the whole point ------------------------------------------------


def test_both_halves_travel_in_a_single_request():
    """Native hybrid exists to avoid paying for two searches. A composition
    that sent two would be the fused path wearing the native path's label."""
    connector = _connector()
    _compose(connector, _policy())
    assert len(connector.searches) == 1


def test_the_single_request_carries_the_words_and_the_vector():
    halves = _rrf(_compose(_connector(), _policy()))
    assert halves["text"]["multi_match"]["query"] == WORDS
    assert halves["knn"]["query_vector"] == [0.5, -0.25]
    assert halves["knn"]["field"] == "embedding"


def test_a_pre_retriever_cluster_gets_the_rank_block_and_no_retriever_tree():
    """An 8.9 cluster rejects `retriever` as an unknown body key, so the
    spelling follows what the cluster said rather than what is newest."""
    body = _compose(_connector(version="8.9.0"), _policy())
    assert body["rank"] == {"rrf": {"window_size": 20, "rank_constant": 60}}
    assert "retriever" not in body


def test_a_retriever_cluster_gets_the_tree_and_no_top_level_query_or_knn():
    """A body using `retriever` may not also carry a top-level query or knn —
    the server rejects the request outright."""
    body = _compose(_connector(version="8.14.0"), _policy())
    assert "rrf" in body["retriever"]
    assert "query" not in body
    assert "knn" not in body
    assert "rank" not in body


# --- governance -----------------------------------------------------------------------


def test_a_masked_field_is_never_matched_against():
    """Matching the words against a value the caller may not see recovers it one
    yes-or-no answer at a time, and a vector clause sitting next to it changes
    nothing about that.

    This dialect renders no mask style at all — a `_search` returns `_source`
    documents as stored — so the refusal arrives one step earlier than on a SQL
    engine: the whole read is refused rather than the field being dropped from
    the matched set. Either way the value is never matched against, which is the
    guarantee; the assertion is on the stronger outcome this engine actually
    produces."""
    with pytest.raises(AccessDenied):
        _run(
            _connector().search_hybrid(
                REVIEWS, WORDS, QUERY, _policy(masking={"ssn": MaskStyle.REDACT}),
                FIELDS, "embedding",
            )
        )


def test_a_denied_field_is_never_matched_against():
    """The other half of the same rule: a field the policy takes away is not in
    the set the words are matched against, so it cannot be recovered by asking
    whether it contains 'a', then 'b'."""
    halves = _rrf(_compose(_connector(), _policy(deny=("ssn",))))
    assert "ssn" not in halves["text"]["multi_match"]["fields"]
    assert halves["text"]["multi_match"]["fields"] == ["_id", "body", "tenant"]


def test_a_caller_named_field_narrows_what_the_words_match():
    """A caller may search fewer fields than the policy allows; it may never
    search more."""
    halves = _rrf(_compose(_connector(), _policy(), columns=["body"]))
    assert halves["text"]["multi_match"]["fields"] == ["body"]


def test_a_field_the_caller_named_but_may_not_see_is_dropped_not_honoured():
    """The honest response to 'search a column you cannot read' is to search
    what the caller may read — never to widen the scope to match the request."""
    halves = _rrf(
        _compose(_connector(), _policy(deny=("ssn",)), columns=["body", "ssn"])
    )
    assert halves["text"]["multi_match"]["fields"] == ["body"]


def test_a_denied_field_is_absent_from_the_source_projection():
    body = _compose(_connector(), _policy(deny=("ssn",)))
    assert body["_source"] == {"includes": ["_id", "body", "tenant", "embedding"]}


def test_a_denied_embedding_field_refuses_the_whole_search():
    """Ranking rows by their distance in a field the caller may not read still
    tells them what is in it — the ordering is the information."""
    with pytest.raises(AccessDenied):
        _run(
            _connector().search_hybrid(
                REVIEWS, WORDS, QUERY, _policy(deny=("embedding",)),
                FIELDS, "embedding",
            )
        )


def test_a_masked_embedding_field_refuses_the_whole_search():
    """Either the values are real and the mask did nothing, or they are
    transformed and the distances are noise presented as relevance."""
    with pytest.raises(AccessDenied):
        _run(
            _connector().search_hybrid(
                REVIEWS, WORDS, QUERY,
                _policy(masking={"embedding": MaskStyle.REDACT}),
                FIELDS, "embedding",
            )
        )


def test_a_denied_object_refuses_the_search():
    """A search cannot become a way around a policy just because it is a
    different verb."""
    with pytest.raises(AccessDenied):
        _run(
            _connector().search_hybrid(
                REVIEWS, WORDS, QUERY, _policy(permission=Permission.NONE),
                FIELDS, "embedding",
            )
        )


def test_the_row_filter_sits_inside_both_retrievers():
    """Filtering the fused hits afterwards would rank the whole index, take the
    top k, and then discard the documents the caller may not see — a tenant
    holding a small slice would get a handful of rows, or none, with no error to
    explain it."""
    halves = _rrf(
        _compose(_connector(), _policy(row_filters=('{"term": {"tenant": "acme"}}',)))
    )
    assert halves["text"]["bool"]["filter"] == [{"term": {"tenant": "acme"}}]
    assert halves["knn"]["filter"] == [{"term": {"tenant": "acme"}}]


def test_a_subject_is_bound_into_the_row_filter_on_both_halves():
    halves = _rrf(
        _compose(
            _connector(),
            _policy(row_filters=('{"term": {"tenant": ":subject"}}',)),
            subject="acme",
        )
    )
    assert halves["text"]["bool"]["filter"] == [{"term": {"tenant": "acme"}}]
    assert halves["knn"]["filter"] == [{"term": {"tenant": "acme"}}]


def test_an_unfiltered_policy_composes_no_filter_key():
    """An empty filter list would be harmless but noisy; the absence says the
    policy constrained nothing, which is what a reader of the composed body
    needs to see."""
    halves = _rrf(_compose(_connector(), _policy()))
    assert "bool" not in halves["text"]
    assert "filter" not in halves["knn"]


def test_the_embedding_field_is_not_one_of_the_fields_the_words_match():
    """Matching text against a dense vector matches nothing, and naming it would
    suggest to a reader of the body that it did something."""
    halves = _rrf(_compose(_connector(), _policy()))
    assert "embedding" not in halves["text"]["multi_match"]["fields"]


def test_a_policy_leaving_only_the_embedding_refuses_rather_than_matching_everything():
    """An empty field list is not 'match nothing' on this engine — it falls back
    to every field in the index, including the ones the policy just took away.
    A hybrid search whose lexical half silently widened to the whole document is
    worse than no hybrid search."""
    fields = ["body", "embedding"]
    with pytest.raises(AccessDenied, match="reads as 'every field'"):
        _run(
            _connector().search_hybrid(
                REVIEWS, WORDS, QUERY, _policy(deny=("body",)),
                fields, "embedding",
            )
        )


# --- what the search body says --------------------------------------------------------


def test_the_row_limit_is_clamped():
    body = _compose(_connector(), _policy(), top_k=10_000)
    assert body["size"] == 200
    assert body["retriever"]["rrf"]["rank_window_size"] == 200
    assert _rrf(body)["knn"]["k"] == 200


def test_the_candidate_pool_is_bounded_so_a_large_top_k_is_not_a_scan():
    body = _compose(_connector(), _policy(), top_k=10_000)
    assert _rrf(body)["knn"]["num_candidates"] == 2000


def test_a_hybrid_search_with_no_words_is_refused_rather_than_run_as_a_vector_search():
    """Silently dropping the lexical half would return a vector search labelled
    as a hybrid one, and nothing downstream could tell."""
    with pytest.raises(ValueError, match="non-empty query string"):
        _run(
            _connector().search_hybrid(
                REVIEWS, "   ", QUERY, _policy(), FIELDS, "embedding"
            )
        )


def test_a_vector_holding_something_that_is_not_a_number_is_refused():
    with pytest.raises(ValueError, match="holds numbers"):
        _run(
            _connector().search_hybrid(
                REVIEWS, WORDS, [1.0, "two"], _policy(), FIELDS, "embedding"
            )
        )


def test_a_failure_names_both_of_the_causes_worth_checking():
    connector = _connector()

    async def execute(query, max_rows=1000, **kwargs):
        raise RuntimeError("unknown key [retriever]")

    connector.execute = execute  # type: ignore[assignment]
    with pytest.raises(VectorSearchUnsupported, match="2 dimensions"):
        _run(
            connector.search_hybrid(
                REVIEWS, WORDS, QUERY, _policy(), FIELDS, "embedding"
            )
        )


# --- honesty about the result ------------------------------------------------------------


def test_the_result_says_the_engine_did_the_fusing():
    """Reported separately from the fused case on purpose: the two cost
    different amounts and can order differently, and somebody debugging a
    surprising order needs to know which produced it."""
    response = _run(
        _connector().search_hybrid(
            REVIEWS, WORDS, QUERY, _policy(), FIELDS, "embedding"
        )
    )
    assert response.native_metadata[RESULT_MODE] == SEARCH_HYBRID_NATIVE
    assert response.native_metadata[RESULT_RANKED] is True


def test_the_result_says_its_score_is_a_rank_fusion_not_a_relevance_figure():
    """Reciprocal rank fusion scores a document by where it placed, never by
    what either list scored it. A consumer that read it as a BM25 relevance or a
    cosine similarity would be comparing a placement with a measurement."""
    response = _run(
        _connector().search_hybrid(
            REVIEWS, WORDS, QUERY, _policy(), FIELDS, "embedding"
        )
    )
    assert response.native_metadata[SCORE_KIND] == SCORE_KIND_RANK_FUSION


def test_every_row_carries_the_score_under_the_shared_column_name():
    connector = _connector(hits=[{"body": "late parcel", "_score": 0.032}])
    response = _run(
        connector.search_hybrid(
            REVIEWS, WORDS, QUERY, _policy(), FIELDS, "embedding"
        )
    )
    assert response.rows[0][SCORE_COLUMN] == 0.032
    assert SCORE_COLUMN in response.columns
