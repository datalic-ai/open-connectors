"""Governed search by meaning on MongoDB, through Atlas Vector Search.

No live deployment. The collection handle and :meth:`execute` are stubbed on the
instance to capture the composed pipeline, following the test style of the other
query-dispatch tests in this package — and capturing is the point rather than a
compromise. What is worth pinning is what the driver *composes*: that the row
filter pre-filters the neighbour search instead of pruning it afterwards, that
the denied field is never named in the projection, that a deployment without the
managed feature is told so rather than handed a stage it cannot parse.

The capability tests matter most of all here. Atlas Vector Search is a property
of one deployment, not of MongoDB, and a self-hosted server answers a
``$vectorSearch`` stage with a complaint about an unrecognised pipeline stage —
which reads like a driver bug and sends whoever is on call looking in the wrong
place.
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

from datalic_mongodb.connector import MongoDBConnector
from datalic_mongodb.vector_search import SCORE_KIND, SCORE_KIND_SIMILARITY


# A MongoDB object is database.collection — there is no schema level.
REVIEWS = ObjectRef(database="shop", name="reviews")
FIELDS = ["_id", "body", "tenant", "ssn", "embedding"]
QUERY = [0.5, -0.25]

VECTOR_INDEX = {
    "name": "reviews_vector",
    "type": "vectorSearch",
    "latestDefinition": {
        "fields": [
            {
                "type": "vector",
                "path": "embedding",
                "numDimensions": 2,
                "similarity": "cosine",
            }
        ]
    },
}

# An Atlas *Search* index — the lexical one. It is not a vector index and
# cannot serve $vectorSearch, however much its name suggests otherwise.
LEXICAL_INDEX = {"name": "reviews_text", "type": "search", "latestDefinition": {}}


def _run(coro):
    return asyncio.new_event_loop().run_until_complete(coro)


class _Cursor:
    def __init__(self, docs: list[dict]) -> None:
        self._docs = docs

    async def to_list(self, length=None) -> list[dict]:
        return self._docs


class _Collection:
    """A collection handle that answers — or refuses — the index probe."""

    def __init__(self, indexes: list[dict], atlas: bool, counter: dict) -> None:
        self._indexes = indexes
        self._atlas = atlas
        self._counter = counter

    def aggregate(self, pipeline):
        self._counter["probes"] = self._counter.get("probes", 0) + 1
        if not self._atlas:
            # What a self-hosted mongod actually says.
            raise RuntimeError(
                "Unrecognized pipeline stage name: '$listSearchIndexes'"
            )
        return _Cursor(self._indexes)


def _connector(
    *,
    indexes: list[dict] | None = None,
    atlas: bool = True,
    rows: list[dict] | None = None,
) -> MongoDBConnector:
    """A connector whose deployment is described by the arguments."""
    connector = MongoDBConnector.__new__(MongoDBConnector)
    connector._atlas_vector_search = None
    connector._search_index_cache = None
    connector.sent = {}
    connector.probe_counter = {}
    connector._coll = lambda name: _Collection(  # type: ignore[assignment]
        [VECTOR_INDEX] if indexes is None else indexes,
        atlas,
        connector.probe_counter,
    )

    async def execute(query, max_rows=1000, **kwargs):
        connector.sent = query
        data = [dict(r) for r in (rows or [])]
        return QueryResponse(
            columns=list(data[0].keys()) if data else [],
            rows=data,
            row_count=len(data),
            database_type="mongodb",
        )

    connector.execute = execute  # type: ignore[assignment]
    return connector


def _policy(
    *,
    deny: tuple[str, ...] = (),
    masking: dict | None = None,
    row_filters: tuple[str, ...] = (),
    permission: Permission = Permission.READ,
    min_group_size: int | None = None,
) -> AccessPolicy:
    kwargs = {}
    if min_group_size is not None:
        kwargs["min_group_size"] = min_group_size
    return AccessPolicy(
        objects={
            REVIEWS: ObjectPolicy(
                permission=permission,
                deny_columns=frozenset(deny),
                mask_columns=masking or {},
                row_filters=row_filters,
                **kwargs,
            )
        },
        default_permission=Permission.NONE,
    )


def _compose(connector, policy, **kwargs) -> list[dict]:
    """Run the search and return the pipeline it sent."""
    _run(
        connector.search_vector(
            REVIEWS, QUERY, policy, FIELDS, "embedding", **kwargs
        )
    )
    return connector.sent["pipeline"]


def _stage(pipeline: list[dict], name: str) -> dict:
    for stage in pipeline:
        if name in stage:
            return stage[name]
    raise AssertionError(f"no {name} stage in {pipeline}")


# --- the capability belongs to the deployment ------------------------------------------


def test_an_undetected_connection_reports_no_vector_capability():
    """Most MongoDB deployments in the world are not Atlas clusters with a
    vector index. Promising a capability the connection may not have produces a
    plan it cannot honour; promising none costs a fallback that still answers."""
    assert _connector().VECTOR_SEARCH_MODE == VECTOR_NONE


def test_a_self_hosted_deployment_reports_no_vector_capability():
    connector = _connector(atlas=False)
    _run(connector.detect_vector_search("reviews"))
    assert connector.VECTOR_SEARCH_MODE == VECTOR_NONE


def test_an_atlas_deployment_corrects_the_shared_table_upward():
    """Upward is the only safe direction, and the reason db-core's table is
    conservative about MongoDB in the first place."""
    connector = _connector()
    _run(connector.detect_vector_search("reviews"))
    assert connector.VECTOR_SEARCH_MODE == VECTOR_NATIVE


def test_the_deployment_is_probed_once_per_collection_and_remembered():
    """The probe is a real round trip, and an index is not created or dropped in
    the middle of a session."""
    connector = _connector()
    _run(connector.detect_vector_search("reviews"))
    _run(connector.detect_vector_search("reviews"))
    assert connector.probe_counter["probes"] == 1


def test_a_self_hosted_deployment_refuses_before_composing_anything():
    """Composing the stage against a server that lacks it produces a complaint
    about an unrecognised pipeline stage, which reads like a driver bug."""
    with pytest.raises(VectorSearchUnsupported, match="does not have Atlas Vector"):
        _run(
            _connector(atlas=False).search_vector(
                REVIEWS, QUERY, _policy(), FIELDS, "embedding"
            )
        )


def test_an_atlas_deployment_without_a_vector_index_says_what_to_create():
    """The embeddings being stored is not enough on its own: $vectorSearch reads
    the index, not the documents."""
    with pytest.raises(VectorSearchUnsupported, match="no vector search index"):
        _run(
            _connector(indexes=[LEXICAL_INDEX]).search_vector(
                REVIEWS, QUERY, _policy(), FIELDS, "embedding"
            )
        )


def test_a_lexical_search_index_is_not_mistaken_for_a_vector_one():
    """They live in the same listing under different types, and naming the wrong
    one fails at the server with a message about the index rather than the
    field."""
    with pytest.raises(VectorSearchUnsupported):
        _run(
            _connector(indexes=[LEXICAL_INDEX]).search_vector(
                REVIEWS, QUERY, _policy(), FIELDS, "embedding"
            )
        )


# --- governance -------------------------------------------------------------------------


def test_a_denied_embedding_field_refuses_the_search():
    """Ranking documents by their distance in a field the caller may not read
    still tells them what is in it — the ordering is the information."""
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


def test_an_aggregate_only_grant_refuses_the_search():
    """That tier exists so individual documents never leave. A ranking is a
    per-document answer: knowing which one came first is knowing what it is
    about."""
    with pytest.raises(AccessDenied, match="aggregate"):
        _run(
            _connector().search_vector(
                REVIEWS,
                QUERY,
                _policy(permission=Permission.AGGREGATE, min_group_size=5),
                FIELDS,
                "embedding",
            )
        )


def test_a_denied_field_is_absent_from_the_projection():
    project = _stage(_compose(_connector(), _policy(deny=("ssn",))), "$project")
    assert "ssn" not in project
    assert project["body"] == 1


def test_a_masked_field_is_projected_as_its_mask_not_as_itself():
    """The mask is composed into the same pipeline, so it cannot be forgotten by
    a second pass that never runs."""
    project = _stage(
        _compose(_connector(), _policy(masking={"ssn": MaskStyle.REDACT})),
        "$project",
    )
    assert project["ssn"] == {"$literal": "***"}


def test_a_row_filter_pre_filters_the_neighbour_search():
    """Inside the stage, not after it. Filtering afterwards would ask for the k
    nearest documents in the whole collection and then discard the ones the
    caller may not see, so a tenant holding a small slice would get a handful of
    documents — or none — with no error to explain it."""
    pipeline = _compose(
        _connector(), _policy(row_filters=('{"tenant": "acme"}',))
    )
    assert _stage(pipeline, "$vectorSearch")["filter"] == {"tenant": "acme"}


def test_the_row_filter_is_also_applied_after_the_search():
    """One cheap pass over at most k documents, so the governance does not rest
    on the managed pre-filter behaving exactly as documented on every tier."""
    pipeline = _compose(
        _connector(), _policy(row_filters=('{"tenant": "acme"}',))
    )
    assert _stage(pipeline, "$match") == {"tenant": "acme"}


def test_a_subject_is_bound_into_the_row_filter():
    pipeline = _compose(
        _connector(),
        _policy(row_filters=('{"tenant": ":subject"}',)),
        subject="acme",
    )
    assert _stage(pipeline, "$vectorSearch")["filter"] == {"tenant": "acme"}


def test_an_unfiltered_policy_composes_no_filter_and_no_match():
    pipeline = _compose(_connector(), _policy())
    assert "filter" not in _stage(pipeline, "$vectorSearch")
    assert not any("$match" in stage for stage in pipeline)


# --- what the pipeline says ---------------------------------------------------------------


def test_the_stage_names_the_index_the_deployment_reported():
    stage = _stage(_compose(_connector(), _policy()), "$vectorSearch")
    assert stage["index"] == "reviews_vector"
    assert stage["path"] == "embedding"
    assert stage["queryVector"] == [0.5, -0.25]


def test_the_row_limit_is_clamped():
    stage = _stage(_compose(_connector(), _policy(), top_k=10_000), "$vectorSearch")
    assert stage["limit"] == 200
    assert stage["numCandidates"] == 2000


def test_the_score_survives_the_projection():
    """The projection is an inclusion mask, so a column it does not name is
    dropped — including the one carrying the relevance number."""
    pipeline = _compose(_connector(), _policy())
    assert _stage(pipeline, "$addFields") == {
        SCORE_COLUMN: {"$meta": "vectorSearchScore"}
    }
    assert _stage(pipeline, "$project")[SCORE_COLUMN] == 1


# --- the query vector ------------------------------------------------------------------------


def test_a_vector_holding_something_that_is_not_a_number_is_refused():
    """Checked before anything is composed, so the failure names the vector
    rather than whatever the server made of a bad stage."""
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
        raise RuntimeError("query vector dimension does not match index")

    connector.execute = execute  # type: ignore[assignment]
    with pytest.raises(VectorSearchUnsupported, match="2 dimensions"):
        _run(
            connector.search_vector(REVIEWS, QUERY, _policy(), FIELDS, "embedding")
        )


# --- honesty about the result -------------------------------------------------------------------


def test_the_result_says_it_is_ranked_by_meaning():
    response = _run(
        _connector().search_vector(REVIEWS, QUERY, _policy(), FIELDS, "embedding")
    )
    assert response.native_metadata[RESULT_MODE] == SEARCH_VECTOR
    assert response.native_metadata[RESULT_RANKED] is True


def test_the_result_says_its_score_is_a_similarity_not_a_distance():
    """vectorSearchScore is a similarity — bigger is better. The SQL drivers put
    a cosine distance in the same column, where smaller is better. A consumer
    that guessed would order the results backwards with no way to notice."""
    response = _run(
        _connector().search_vector(REVIEWS, QUERY, _policy(), FIELDS, "embedding")
    )
    assert response.native_metadata[SCORE_KIND] == SCORE_KIND_SIMILARITY
