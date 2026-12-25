"""Governed hybrid search on OpenSearch, through the ``hybrid`` query.

No live cluster. :meth:`execute` is stubbed on the instance to capture the
composed search body, following the style of the other query-dispatch tests in
this package — and capturing is the point rather than a compromise. What is
worth pinning is what the driver *composes*: that one request carries both
halves and the pipeline that makes their scores comparable, that a denied field
is never matched against, that the row filter sits inside both sub-queries, that
the combined score is labelled as a rescaled average rather than as a relevance
figure. A live cluster would prove the plugin works; it would not prove any of
that, because a passing search looks the same whether or not the filter was
there.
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

from datalic_opensearch import OpenSearchConnector
from datalic_opensearch.hybrid_search import (
    NEURAL_SEARCH_PLUGIN,
    SCORE_KIND_NORMALIZED_FUSION,
)
from datalic_opensearch.vector_search import KNN_PLUGIN, SCORE_KIND


# OpenSearch has no logical schema — an index is a top-level name.
REVIEWS = ObjectRef(database="os-cluster", name="reviews")
FIELDS = ["_id", "body", "tenant", "ssn", "embedding"]
WORDS = "late delivery"
QUERY = [0.5, -0.25]
BOTH_PLUGINS = [KNN_PLUGIN, NEURAL_SEARCH_PLUGIN]


def _run(coro):
    return asyncio.new_event_loop().run_until_complete(coro)


class _Cat:
    def __init__(self, components: list[str]) -> None:
        self._components = components
        self.calls = 0

    async def plugins(self, format: str = "json") -> list[dict]:
        self.calls += 1
        return [{"component": c} for c in self._components]


class _Client:
    """The two cluster calls the capability detection makes."""

    def __init__(self, components: list[str], version: str) -> None:
        self.cat = _Cat(components)
        self._version = version
        self.info_calls = 0

    async def info(self) -> dict:
        self.info_calls += 1
        return {"version": {"number": self._version}}


def _connector(
    *,
    plugins: list[str] | None = None,
    version: str = "2.15.0",
    hits: list[dict] | None = None,
) -> OpenSearchConnector:
    """A connector that reports its plugins and version, and captures what it sends."""
    connector = OpenSearchConnector({"host": "localhost"})
    connector._client = _Client(  # type: ignore[assignment]
        BOTH_PLUGINS if plugins is None else plugins, version
    )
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
            database_type="opensearch",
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


def _sub_queries(body: dict) -> dict:
    """The two sub-queries the hybrid clause carries."""
    queries = body["query"]["hybrid"]["queries"]
    return {"text": queries[0], "knn": queries[1]["knn"]["embedding"]}


# --- the capability is per cluster ---------------------------------------------------


def test_an_undetected_connection_reports_what_the_shared_table_already_says():
    """A control plane planning without a live connection should read one
    answer, not two."""
    assert _connector().HYBRID_SEARCH_MODE == HYBRID_NATIVE


def test_a_cluster_with_both_plugins_and_a_recent_version_reports_a_native_hybrid():
    connector = _connector()
    _run(connector.detect_hybrid_search())
    assert connector.HYBRID_SEARCH_MODE == HYBRID_NATIVE


def test_a_cluster_without_the_neural_search_plugin_reports_that_the_caller_must_fuse():
    """k-NN alone is not enough: the hybrid query clause and the normalisation
    processor both come from the other plugin, so this cluster can search by
    meaning and still cannot combine the two."""
    connector = _connector(plugins=[KNN_PLUGIN])
    _run(connector.detect_hybrid_search())
    assert connector.HYBRID_SEARCH_MODE == HYBRID_FUSED


def test_a_cluster_without_the_knn_plugin_reports_that_the_caller_must_fuse():
    connector = _connector(plugins=[NEURAL_SEARCH_PLUGIN])
    _run(connector.detect_hybrid_search())
    assert connector.HYBRID_SEARCH_MODE == HYBRID_FUSED


def test_a_cluster_too_old_for_a_pipeline_in_the_body_reports_that_the_caller_must_fuse():
    """Before 2.14 the pipeline is a cluster object somebody has to create.
    This driver is read-only: it will not create one, and it will not guess the
    name of one somebody else made."""
    connector = _connector(version="2.11.0")
    _run(connector.detect_hybrid_search())
    assert connector.HYBRID_SEARCH_MODE == HYBRID_FUSED


def test_the_cluster_is_asked_once_and_remembered():
    """Two round trips in front of every search buy nothing: plugins are not
    installed and versions do not change under a live connection."""
    connector = _connector()
    _run(connector.detect_hybrid_search())
    _run(connector.detect_hybrid_search())
    assert connector._client.cat.calls == 1
    assert connector._client.info_calls == 1


def test_the_one_plugin_call_also_answers_the_knn_question():
    """The k-NN capability is a fact about the same plugin list. Paying for a
    second round trip to learn it again would be waste."""
    connector = _connector()
    _run(connector.detect_hybrid_search())
    _run(connector.detect_vector_search())
    assert connector._client.cat.calls == 1


def test_a_missing_plugin_is_answered_without_asking_for_a_version():
    """The version only decides how the pipeline travels, and a cluster that
    cannot run the query at all has no pipeline to carry."""
    connector = _connector(plugins=[])
    _run(connector.detect_hybrid_search())
    assert connector._client.info_calls == 0


def test_a_build_qualifier_does_not_turn_a_readable_version_into_a_refusal():
    connector = _connector(version="2.14.0-SNAPSHOT")
    _run(connector.detect_hybrid_search())
    assert connector.HYBRID_SEARCH_MODE == HYBRID_NATIVE


def test_an_unreadable_cluster_version_refuses_rather_than_guessing():
    with pytest.raises(VectorSearchUnsupported, match="major.minor"):
        _run(_connector(version="").detect_hybrid_search())


def test_a_cluster_that_cannot_fuse_refuses_before_composing_anything():
    """The refusal names both plugins and the version, so the reader learns what
    to install rather than reading a server error about an unknown query
    clause."""
    with pytest.raises(VectorSearchUnsupported, match="fuse the two ranked lists"):
        _run(
            _connector(plugins=[KNN_PLUGIN]).search_hybrid(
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
    subs = _sub_queries(_compose(_connector(), _policy()))
    assert subs["text"]["multi_match"]["query"] == WORDS
    assert subs["knn"]["vector"] == [0.5, -0.25]


def test_the_request_carries_its_own_normalisation_pipeline():
    """Without the pipeline the query still runs and returns hits ranked by
    whichever sub-query scored higher on a scale the other never shared — one
    half wearing both names, and nothing in the result would say so."""
    body = _compose(_connector(), _policy())
    processor = body["search_pipeline"]["phase_results_processors"][0]
    assert processor["normalization-processor"] == {
        "normalization": {"technique": "min_max"},
        "combination": {"technique": "arithmetic_mean"},
    }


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
    subs = _sub_queries(_compose(_connector(), _policy(deny=("ssn",))))
    assert subs["text"]["multi_match"]["fields"] == ["_id", "body", "tenant"]


def test_a_caller_named_field_narrows_what_the_words_match():
    """A caller may search fewer fields than the policy allows; it may never
    search more."""
    subs = _sub_queries(_compose(_connector(), _policy(), columns=["body"]))
    assert subs["text"]["multi_match"]["fields"] == ["body"]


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


def test_the_row_filter_sits_inside_both_sub_queries():
    """Filtering the combined hits afterwards would rank the whole index, take
    the top k, and then discard the documents the caller may not see — a tenant
    holding a small slice would get a handful of rows, or none, with no error to
    explain it."""
    subs = _sub_queries(
        _compose(_connector(), _policy(row_filters=('{"term": {"tenant": "acme"}}',)))
    )
    assert subs["text"]["bool"]["filter"] == [{"term": {"tenant": "acme"}}]
    assert subs["knn"]["filter"] == {
        "bool": {"filter": [{"term": {"tenant": "acme"}}]}
    }


def test_a_subject_is_bound_into_the_row_filter_on_both_halves():
    subs = _sub_queries(
        _compose(
            _connector(),
            _policy(row_filters=('{"term": {"tenant": ":subject"}}',)),
            subject="acme",
        )
    )
    assert subs["text"]["bool"]["filter"] == [{"term": {"tenant": "acme"}}]
    assert subs["knn"]["filter"] == {
        "bool": {"filter": [{"term": {"tenant": "acme"}}]}
    }


def test_an_unfiltered_policy_composes_no_filter_key():
    """An empty filter list would be harmless but noisy; the absence says the
    policy constrained nothing, which is what a reader of the composed body
    needs to see."""
    subs = _sub_queries(_compose(_connector(), _policy()))
    assert "bool" not in subs["text"]
    assert "filter" not in subs["knn"]


def test_the_embedding_field_is_not_one_of_the_fields_the_words_match():
    """Matching text against a dense vector matches nothing, and naming it would
    suggest to a reader of the body that it did something."""
    subs = _sub_queries(_compose(_connector(), _policy()))
    assert "embedding" not in subs["text"]["multi_match"]["fields"]


def test_a_policy_leaving_only_the_embedding_refuses_rather_than_matching_everything():
    """An empty field list is not 'match nothing' on this engine — it falls back
    to every field in the index, including the ones the policy just took away."""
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
    assert _sub_queries(body)["knn"]["k"] == 200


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


def test_a_failure_names_the_width_to_check():
    """The commonest real mistake: embeddings from one model searched with a
    vector from another."""
    connector = _connector()

    async def execute(query, max_rows=1000, **kwargs):
        raise RuntimeError("query vector has an invalid dimension")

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


def test_the_result_says_its_score_is_a_rescaled_average_not_a_relevance_figure():
    """The normalisation processor rescales each sub-query's hits into a common
    range and averages them, so the number depends on the other hits in the same
    result set. A consumer reading it as a BM25 relevance would be comparing it
    with something it is not."""
    response = _run(
        _connector().search_hybrid(
            REVIEWS, WORDS, QUERY, _policy(), FIELDS, "embedding"
        )
    )
    assert response.native_metadata[SCORE_KIND] == SCORE_KIND_NORMALIZED_FUSION


def test_every_row_carries_the_score_under_the_shared_column_name():
    connector = _connector(hits=[{"body": "late parcel", "_score": 0.74}])
    response = _run(
        connector.search_hybrid(
            REVIEWS, WORDS, QUERY, _policy(), FIELDS, "embedding"
        )
    )
    assert response.rows[0][SCORE_COLUMN] == 0.74
    assert SCORE_COLUMN in response.columns
