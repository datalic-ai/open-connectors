"""Governed search by meaning on Elasticsearch, through ``knn``.

No live cluster. :meth:`execute` is stubbed on the instance to capture the
composed search body, following the style of the other query-dispatch tests in
this package — and capturing is the point rather than a compromise. What is
worth pinning is what the driver *composes*: that the row filter sits inside the
``knn`` clause where it pre-filters the neighbour search, that the denied field
is never named in ``_source``, that the score is reported as a similarity rather
than a distance. A live cluster would prove ``knn`` works; it would not prove any
of that, because a passing search looks the same whether or not the filter was
there.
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
    QueryResponse,
    RESULT_MODE,
    RESULT_RANKED,
    SCORE_COLUMN,
    SEARCH_VECTOR,
    VECTOR_NATIVE,
    VECTOR_NONE,
    VectorSearchUnsupported,
)

from datalic_elasticsearch import ElasticsearchConnector
from datalic_elasticsearch.vector_search import SCORE_KIND, SCORE_KIND_SIMILARITY


# Elasticsearch has no logical schema — an index is a top-level name.
REVIEWS = ObjectRef(database="es-cluster", name="reviews")
FIELDS = ["_id", "body", "tenant", "ssn", "embedding"]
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
    *, version: str = "8.13.0", hits: list[dict] | None = None
) -> ElasticsearchConnector:
    """A connector that reports a cluster version and captures what it sends."""
    connector = ElasticsearchConnector({"host": "localhost"})
    connector._client = _Info(version)  # type: ignore[assignment]
    connector.sent: dict = {}  # type: ignore[attr-defined]

    async def execute(query, max_rows=1000, **kwargs):
        connector.sent = query  # type: ignore[attr-defined]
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
        connector.search_vector(
            REVIEWS, QUERY, policy, FIELDS, "embedding", **kwargs
        )
    )
    return connector.sent


# --- the capability is per cluster ---------------------------------------------------


def test_an_undetected_connection_reports_what_the_shared_table_already_says():
    """A control plane planning without a live connection should read one
    answer, not two."""
    assert _connector().VECTOR_SEARCH_MODE == VECTOR_NATIVE


def test_a_cluster_without_a_knn_clause_reports_no_vector_capability():
    """Version 7 has dense_vector fields but no approximate nearest-neighbour
    search over them. Correcting the shared table downward removes a promise,
    which is always safe; adding one produces plans the connection cannot
    honour."""
    connector = _connector(version="7.17.9")
    _run(connector.detect_vector_search())
    assert connector.VECTOR_SEARCH_MODE == VECTOR_NONE


def test_an_eight_x_cluster_reports_the_capability():
    connector = _connector(version="8.13.0")
    _run(connector.detect_vector_search())
    assert connector.VECTOR_SEARCH_MODE == VECTOR_NATIVE


def test_the_cluster_version_is_asked_for_once_and_remembered():
    """A round trip in front of every search buys nothing: a cluster does not
    change major version under a live connection."""
    connector = _connector()
    _run(connector.detect_vector_search())
    _run(connector.detect_vector_search())
    assert connector._client.calls == 1


def test_a_seven_x_cluster_refuses_before_composing_anything():
    """Saying so beats a server error naming a clause the reader has never
    heard of."""
    with pytest.raises(VectorSearchUnsupported, match="no knn search clause"):
        _run(
            _connector(version="7.17.9").search_vector(
                REVIEWS, QUERY, _policy(), FIELDS, "embedding"
            )
        )


def test_an_unreadable_cluster_version_refuses_rather_than_guessing():
    with pytest.raises(VectorSearchUnsupported, match="cannot be read as a number"):
        _run(_connector(version="").detect_vector_search())


# --- governance -----------------------------------------------------------------------


def test_a_denied_embedding_field_refuses_the_search():
    """Ranking rows by their distance in a field the caller may not read still
    tells them what is in it — the ordering is the information."""
    with pytest.raises(AccessDenied):
        _run(
            _connector().search_vector(
                REVIEWS, QUERY, _policy(deny=("embedding",)), FIELDS, "embedding"
            )
        )


def test_a_masked_embedding_field_refuses_the_search():
    """Either the values are real and the mask did nothing, or they are
    transformed and the distances are noise presented as relevance."""
    with pytest.raises(AccessDenied):
        _run(
            _connector().search_vector(
                REVIEWS,
                QUERY,
                _policy(masking={"embedding": MaskStyle.REDACT}),
                FIELDS,
                "embedding",
            )
        )


def test_a_denied_object_refuses_the_search():
    with pytest.raises(AccessDenied):
        _run(
            _connector().search_vector(
                REVIEWS,
                QUERY,
                _policy(permission=Permission.NONE),
                FIELDS,
                "embedding",
            )
        )


def test_a_denied_field_is_absent_from_the_source_projection():
    body = _compose(_connector(), _policy(deny=("ssn",)))
    assert body["_source"] == {
        "includes": ["_id", "body", "tenant", "embedding"]
    }


def test_a_row_filter_pre_filters_the_neighbour_search():
    """Inside the knn clause, not beside it. Filtering afterwards would ask for
    the k nearest documents in the whole index and then discard the ones the
    caller may not see, so a tenant holding a small slice would get a handful of
    rows — or none — with no error to explain it."""
    body = _compose(
        _connector(), _policy(row_filters=('{"term": {"tenant": "acme"}}',))
    )
    assert body["knn"]["filter"] == [{"term": {"tenant": "acme"}}]


def test_a_subject_is_bound_into_the_row_filter():
    body = _compose(
        _connector(),
        _policy(row_filters=('{"term": {"tenant": ":subject"}}',)),
        subject="acme",
    )
    assert body["knn"]["filter"] == [{"term": {"tenant": "acme"}}]


def test_an_unfiltered_policy_composes_no_filter_key():
    """An empty filter list would be harmless but noisy; the absence says the
    policy constrained nothing, which is what a reader of the composed body
    needs to see."""
    assert "filter" not in _compose(_connector(), _policy())["knn"]


# --- what the search body says --------------------------------------------------------


def test_the_knn_clause_names_the_embedding_field_and_carries_the_vector():
    body = _compose(_connector(), _policy())
    assert body["index"] == "reviews"
    assert body["knn"]["field"] == "embedding"
    assert body["knn"]["query_vector"] == [0.5, -0.25]


def test_the_row_limit_is_clamped():
    body = _compose(_connector(), _policy(), top_k=10_000)
    assert body["knn"]["k"] == 200
    assert body["size"] == 200


def test_the_candidate_pool_is_bounded_so_a_large_top_k_is_not_a_scan():
    body = _compose(_connector(), _policy(), top_k=10_000)
    assert body["knn"]["num_candidates"] == 2000


# --- the query vector ------------------------------------------------------------------


def test_a_vector_holding_something_that_is_not_a_number_is_refused():
    """Checked before anything is composed, so the failure names the vector
    rather than whatever the engine made of a bad clause."""
    with pytest.raises(ValueError, match="holds numbers"):
        _run(
            _connector().search_vector(
                REVIEWS, [1.0, "two"], _policy(), FIELDS, "embedding"
            )
        )


def test_a_failure_names_the_width_to_check():
    """The commonest real mistake: embeddings from one model searched with a
    vector from another."""
    connector = _connector()

    async def execute(query, max_rows=1000, **kwargs):
        raise RuntimeError("the query vector has a different dimension")

    connector.execute = execute  # type: ignore[assignment]
    with pytest.raises(VectorSearchUnsupported, match="2 dimensions"):
        _run(
            connector.search_vector(REVIEWS, QUERY, _policy(), FIELDS, "embedding")
        )


# --- honesty about the result ------------------------------------------------------------


def test_the_result_says_it_is_ranked_by_meaning():
    response = _run(
        _connector().search_vector(REVIEWS, QUERY, _policy(), FIELDS, "embedding")
    )
    assert response.native_metadata[RESULT_MODE] == SEARCH_VECTOR
    assert response.native_metadata[RESULT_RANKED] is True


def test_the_result_says_its_score_is_a_similarity_not_a_distance():
    """knn returns a similarity — bigger is better. The SQL drivers put a cosine
    distance in the same column, where smaller is better. A consumer that
    guessed would order the results backwards with no way to notice."""
    response = _run(
        _connector().search_vector(REVIEWS, QUERY, _policy(), FIELDS, "embedding")
    )
    assert response.native_metadata[SCORE_KIND] == SCORE_KIND_SIMILARITY


def test_every_row_carries_the_score_under_the_shared_column_name():
    """A consumer reading a search result should not have to know which engine
    produced it to find the relevance number."""
    connector = _connector(hits=[{"body": "late parcel", "_score": 0.91}])
    response = _run(
        connector.search_vector(REVIEWS, QUERY, _policy(), FIELDS, "embedding")
    )
    assert response.rows[0][SCORE_COLUMN] == 0.91
    assert SCORE_COLUMN in response.columns
