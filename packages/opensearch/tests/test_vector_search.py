"""Governed search by meaning on OpenSearch, through the k-NN query.

No live cluster. :meth:`execute` is stubbed on the instance to capture the
composed search body, following the style of the other query-dispatch tests in
this package — and capturing is the point rather than a compromise. What is
worth pinning is what the driver *composes*: that the row filter sits inside the
k-NN clause where it pre-filters the neighbour search, that the denied field is
never named in ``_source``, that the score is reported as a similarity rather
than a distance. A live cluster would prove the plugin works; it would not prove
any of that, because a passing search looks the same whether or not the filter
was there.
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

from datalic_opensearch import OpenSearchConnector
from datalic_opensearch.vector_search import (
    KNN_PLUGIN,
    SCORE_KIND,
    SCORE_KIND_SIMILARITY,
)


# OpenSearch has no logical schema — an index is a top-level name.
REVIEWS = ObjectRef(database="os-cluster", name="reviews")
FIELDS = ["_id", "body", "tenant", "ssn", "embedding"]
QUERY = [0.5, -0.25]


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
    """The one cluster call the capability detection makes."""

    def __init__(self, components: list[str]) -> None:
        self.cat = _Cat(components)


def _connector(
    *, plugins: list[str] | None = None, hits: list[dict] | None = None
) -> OpenSearchConnector:
    """A connector that reports its plugins and captures what it sends."""
    connector = OpenSearchConnector({"host": "localhost"})
    connector._client = _Client(  # type: ignore[assignment]
        [KNN_PLUGIN] if plugins is None else plugins
    )
    connector.sent: dict = {}  # type: ignore[attr-defined]

    async def execute(query, max_rows=1000, **kwargs):
        connector.sent = query  # type: ignore[attr-defined]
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


def test_a_cluster_without_the_knn_plugin_reports_no_vector_capability():
    """The minimum distribution ships without it, and a managed cluster can be
    built either way. Correcting the shared table downward removes a promise,
    which is always safe; adding one produces plans the connection cannot
    honour."""
    connector = _connector(plugins=["opensearch-sql"])
    _run(connector.detect_vector_search())
    assert connector.VECTOR_SEARCH_MODE == VECTOR_NONE


def test_a_cluster_with_the_knn_plugin_reports_the_capability():
    connector = _connector()
    _run(connector.detect_vector_search())
    assert connector.VECTOR_SEARCH_MODE == VECTOR_NATIVE


def test_the_plugin_list_is_asked_for_once_and_remembered():
    """A round trip in front of every search buys nothing: a plugin is not
    installed or removed under a live client."""
    connector = _connector()
    _run(connector.detect_vector_search())
    _run(connector.detect_vector_search())
    assert connector._client.cat.calls == 1


def test_a_cluster_without_the_plugin_refuses_before_composing_anything():
    """Saying so beats a server error naming a query clause the reader has never
    heard of."""
    with pytest.raises(VectorSearchUnsupported, match="opensearch-knn"):
        _run(
            _connector(plugins=[]).search_vector(
                REVIEWS, QUERY, _policy(), FIELDS, "embedding"
            )
        )


def test_a_cluster_that_will_not_list_its_plugins_refuses_rather_than_guessing():
    connector = _connector()

    async def plugins(format: str = "json"):
        raise RuntimeError("security plugin blocked the cat API")

    connector._client.cat.plugins = plugins  # type: ignore[assignment]
    with pytest.raises(VectorSearchUnsupported, match="would not report"):
        _run(connector.detect_vector_search())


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
    """Inside the k-NN clause, not beside it. Filtering afterwards would ask for
    the k nearest documents in the whole index and then discard the ones the
    caller may not see, so a tenant holding a small slice would get a handful of
    rows — or none — with no error to explain it."""
    body = _compose(
        _connector(), _policy(row_filters=('{"term": {"tenant": "acme"}}',))
    )
    assert body["query"]["knn"]["embedding"]["filter"] == {
        "bool": {"filter": [{"term": {"tenant": "acme"}}]}
    }


def test_a_subject_is_bound_into_the_row_filter():
    body = _compose(
        _connector(),
        _policy(row_filters=('{"term": {"tenant": ":subject"}}',)),
        subject="acme",
    )
    assert body["query"]["knn"]["embedding"]["filter"] == {
        "bool": {"filter": [{"term": {"tenant": "acme"}}]}
    }


def test_an_unfiltered_policy_composes_no_filter_key():
    """An empty filter would be harmless but noisy; the absence says the policy
    constrained nothing, which is what a reader of the composed body needs to
    see."""
    body = _compose(_connector(), _policy())
    assert "filter" not in body["query"]["knn"]["embedding"]


# --- what the search body says --------------------------------------------------------


def test_the_knn_clause_is_keyed_on_the_embedding_field_and_carries_the_vector():
    body = _compose(_connector(), _policy())
    assert body["index"] == "reviews"
    assert body["query"]["knn"]["embedding"]["vector"] == [0.5, -0.25]


def test_the_row_limit_is_clamped():
    body = _compose(_connector(), _policy(), top_k=10_000)
    assert body["query"]["knn"]["embedding"]["k"] == 200
    assert body["size"] == 200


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
        raise RuntimeError("query vector has invalid dimension")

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
    """The k-NN query returns a similarity — bigger is better. The SQL drivers
    put a cosine distance in the same column, where smaller is better. A
    consumer that guessed would order the results backwards with no way to
    notice."""
    response = _run(
        _connector().search_vector(REVIEWS, QUERY, _policy(), FIELDS, "embedding")
    )
    assert response.native_metadata[SCORE_KIND] == SCORE_KIND_SIMILARITY


def test_every_row_carries_the_score_under_the_shared_column_name():
    """A consumer reading a search result should not have to know which engine
    produced it to find the relevance number."""
    connector = _connector(hits=[{"body": "late parcel", "_score": 0.88}])
    response = _run(
        connector.search_vector(REVIEWS, QUERY, _policy(), FIELDS, "embedding")
    )
    assert response.rows[0][SCORE_COLUMN] == 0.88
    assert SCORE_COLUMN in response.columns
