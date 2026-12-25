"""Governed search by meaning on Neo4j, through a vector index.

No live database. ``_run_query`` is stubbed on the instance to capture the Cypher
and the parameters the driver composed, following the style of the other
query-composition tests in this package — and capturing is the point rather than
a compromise. What is worth pinning is what the driver *composes*: that the
predicate is a bound parameter and never spliced text, that the denied property
is absent from the RETURN, that the order is descending because this is a
similarity and not a distance. A live database would prove the procedure runs; it
would not prove any of that, because a passing query looks the same whether or
not the filter was there.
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
    VECTOR_NATIVE,
    VECTOR_NONE,
    VectorSearchUnsupported,
)

from datalic_neo4j.connector import Neo4jConnector
from datalic_neo4j.vector_search import SCORE_KIND, SCORE_KIND_SIMILARITY


# Neo4j has no schema level — a label is a top-level name.
REVIEW = ObjectRef(database="neo4j", name="Review")
PROPS = ["body", "tenant", "ssn", "embedding"]
QUERY = [0.5, -0.25]

VECTOR_INDEX = {
    "name": "review_embedding",
    "type": "VECTOR",
    "labelsOrTypes": ["Review"],
    "properties": ["embedding"],
}

# A plain property index on the same property. It is not a vector index and the
# procedure cannot read it, however much its coverage suggests otherwise.
RANGE_INDEX = {
    "name": "review_body",
    "type": "RANGE",
    "labelsOrTypes": ["Review"],
    "properties": ["embedding"],
}


def _run(coro):
    return asyncio.new_event_loop().run_until_complete(coro)


def _connector(
    *, indexes: list[dict] | None = None, records: list[dict] | None = None
) -> Neo4jConnector:
    """A connector whose database is described by the arguments."""
    connector = Neo4jConnector({"database": "neo4j"})
    connector.sent: dict = {}  # type: ignore[attr-defined]
    connector.listings = 0  # type: ignore[attr-defined]
    listed = [VECTOR_INDEX] if indexes is None else indexes

    async def run_query(cypher: str, **params):
        if cypher == "SHOW INDEXES":
            connector.listings += 1  # type: ignore[attr-defined]
            return list(listed)
        connector.sent = {"cypher": cypher, "params": params}  # type: ignore[attr-defined]
        return list(records or [])

    connector._run_query = run_query  # type: ignore[assignment]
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
            REVIEW: ObjectPolicy(
                permission=permission,
                deny_columns=frozenset(deny),
                mask_columns=masking or {},
                row_filters=row_filters,
            )
        },
        default_permission=Permission.NONE,
    )


def _compose(connector, policy, **kwargs) -> dict:
    """Run the search and return the Cypher and parameters it sent."""
    _run(
        connector.search_vector(REVIEW, QUERY, policy, PROPS, "embedding", **kwargs)
    )
    return connector.sent


# --- the capability belongs to the database ---------------------------------------------


def test_an_undetected_connection_reports_no_vector_capability():
    """A vector index is per database, and most graphs do not have one.
    Promising a capability the connection may not have produces a plan it cannot
    honour; promising none costs a fallback that still answers."""
    assert _connector().VECTOR_SEARCH_MODE == VECTOR_NONE


def test_a_database_with_no_vector_index_reports_no_vector_capability():
    connector = _connector(indexes=[RANGE_INDEX])
    _run(connector.detect_vector_search())
    assert connector.VECTOR_SEARCH_MODE == VECTOR_NONE


def test_a_database_with_a_vector_index_corrects_the_shared_table_upward():
    """Upward is the only safe direction, and the reason db-core's table is
    conservative about Neo4j in the first place."""
    connector = _connector()
    _run(connector.detect_vector_search())
    assert connector.VECTOR_SEARCH_MODE == VECTOR_NATIVE


def test_the_index_listing_is_asked_for_once_and_remembered():
    """The listing is a real round trip, and an index is not created or dropped
    in the middle of a session."""
    connector = _connector()
    _run(connector.detect_vector_search())
    _run(connector.detect_vector_search())
    assert connector.listings == 1


def test_a_database_without_a_vector_index_says_what_to_create():
    """The property holding embeddings is not enough on its own: the procedure
    reads an index, not the nodes."""
    with pytest.raises(VectorSearchUnsupported, match="no vector index"):
        _run(
            _connector(indexes=[]).search_vector(
                REVIEW, QUERY, _policy(), PROPS, "embedding"
            )
        )


def test_a_range_index_is_not_mistaken_for_a_vector_one():
    with pytest.raises(VectorSearchUnsupported, match="no vector index"):
        _run(
            _connector(indexes=[RANGE_INDEX]).search_vector(
                REVIEW, QUERY, _policy(), PROPS, "embedding"
            )
        )


def test_an_index_on_another_label_does_not_answer_for_this_one():
    other = dict(VECTOR_INDEX, labelsOrTypes=["Ticket"])
    with pytest.raises(VectorSearchUnsupported, match="no vector index"):
        _run(
            _connector(indexes=[other]).search_vector(
                REVIEW, QUERY, _policy(), PROPS, "embedding"
            )
        )


# --- governance -------------------------------------------------------------------------


def test_a_denied_embedding_property_refuses_the_search():
    """Ranking nodes by their distance in a property the caller may not read
    still tells them what is in it — the ordering is the information."""
    with pytest.raises(AccessDenied):
        _run(
            _connector().search_vector(
                REVIEW, QUERY, _policy(deny=("embedding",)), PROPS, "embedding"
            )
        )


def test_a_masked_embedding_property_refuses_the_search():
    """Either the values are real and the mask did nothing, or they are
    transformed and the distances are noise presented as relevance."""
    with pytest.raises(AccessDenied):
        _run(
            _connector().search_vector(
                REVIEW,
                QUERY,
                _policy(masking={"embedding": MaskStyle.REDACT}),
                PROPS,
                "embedding",
            )
        )


def test_a_denied_object_refuses_the_search():
    with pytest.raises(AccessDenied):
        _run(
            _connector().search_vector(
                REVIEW,
                QUERY,
                _policy(permission=Permission.NONE),
                PROPS,
                "embedding",
            )
        )


def test_a_denied_property_is_absent_from_the_return_projection():
    cypher = _compose(_connector(), _policy(deny=("ssn",)))["cypher"]
    assert "`ssn`" not in cypher
    assert "n.`body` AS `body`" in cypher


def test_a_row_filter_becomes_a_bound_predicate_never_spliced_text():
    """Filter text spliced into Cypher would be an injection surface, so the
    driver composes the predicate and binds the value."""
    sent = _compose(
        _connector(),
        _policy(row_filters=('{"property": "tenant", "equals": "acme"}',)),
    )
    assert "n.`tenant` = $f0" in sent["cypher"]
    assert sent["params"]["f0"] == "acme"
    assert "acme" not in sent["cypher"]


def test_a_subject_is_bound_as_a_parameter():
    sent = _compose(
        _connector(),
        _policy(row_filters=('{"property": "tenant", "equals": ":subject"}',)),
        subject="acme",
    )
    assert "n.`tenant` = $subject" in sent["cypher"]
    assert sent["params"]["subject"] == "acme"


def test_an_unfiltered_policy_composes_no_where_clause():
    assert "WHERE" not in _compose(_connector(), _policy())["cypher"]


def test_a_filtered_search_asks_the_index_for_a_bigger_pool():
    """The procedure takes no filter, so the filter runs on what it yields. Ask
    for exactly k and a caller who may see a tenth of the graph gets two rows
    back out of twenty, with nothing to say why."""
    sent = _compose(
        _connector(),
        _policy(row_filters=('{"property": "tenant", "equals": "acme"}',)),
        top_k=20,
    )
    assert sent["params"]["pool"] == 200
    assert sent["cypher"].endswith("LIMIT 20")


# --- what the Cypher says -----------------------------------------------------------------


def test_the_procedure_is_called_with_the_index_the_database_reported():
    sent = _compose(_connector(), _policy())
    assert "CALL db.index.vector.queryNodes($index, $pool, $vector)" in sent["cypher"]
    assert sent["params"]["index"] == "review_embedding"
    assert sent["params"]["vector"] == [0.5, -0.25]


def test_the_order_is_descending_because_this_is_a_similarity():
    assert "ORDER BY score DESC" in _compose(_connector(), _policy())["cypher"]


def test_the_score_is_returned_under_the_shared_column_name():
    """A consumer reading a search result should not have to know which engine
    produced it to find the relevance number."""
    cypher = _compose(_connector(), _policy())["cypher"]
    assert f"score AS `{SCORE_COLUMN}`" in cypher


def test_the_row_limit_is_clamped():
    sent = _compose(_connector(), _policy(), top_k=10_000)
    assert sent["cypher"].endswith("LIMIT 200")
    assert sent["params"]["pool"] == 200


# --- the query vector ------------------------------------------------------------------------


def test_a_vector_holding_something_that_is_not_a_number_is_refused():
    """Checked before anything is composed, so the failure names the vector
    rather than whatever the procedure made of a bad argument."""
    with pytest.raises(ValueError, match="holds numbers"):
        _run(
            _connector().search_vector(
                REVIEW, [1.0, "two"], _policy(), PROPS, "embedding"
            )
        )


def test_a_failure_names_the_width_to_check():
    """The commonest real mistake: embeddings from one model searched with a
    vector from another."""
    connector = _connector()

    async def run_query(cypher: str, **params):
        if cypher == "SHOW INDEXES":
            return [VECTOR_INDEX]
        raise RuntimeError("Index query vector has 2 dimensions, expected 1536")

    connector._run_query = run_query  # type: ignore[assignment]
    with pytest.raises(VectorSearchUnsupported, match="2 dimensions"):
        _run(
            connector.search_vector(REVIEW, QUERY, _policy(), PROPS, "embedding")
        )


# --- honesty about the result -------------------------------------------------------------------


def test_the_result_says_it_is_ranked_by_meaning():
    response = _run(
        _connector().search_vector(REVIEW, QUERY, _policy(), PROPS, "embedding")
    )
    assert response.native_metadata[RESULT_MODE] == SEARCH_VECTOR
    assert response.native_metadata[RESULT_RANKED] is True


def test_the_result_says_its_score_is_a_similarity_not_a_distance():
    """The procedure yields a similarity — bigger is better. The SQL drivers put
    a cosine distance in the same column, where smaller is better. A consumer
    that guessed would order the results backwards with no way to notice."""
    response = _run(
        _connector().search_vector(REVIEW, QUERY, _policy(), PROPS, "embedding")
    )
    assert response.native_metadata[SCORE_KIND] == SCORE_KIND_SIMILARITY


def test_the_rows_carry_the_projected_properties_and_the_score():
    connector = _connector(
        records=[{"body": "late parcel", "tenant": "acme", SCORE_COLUMN: 0.94}]
    )
    response = _run(
        connector.search_vector(REVIEW, QUERY, _policy(), PROPS, "embedding")
    )
    assert response.rows[0][SCORE_COLUMN] == 0.94
    assert SCORE_COLUMN in response.columns
