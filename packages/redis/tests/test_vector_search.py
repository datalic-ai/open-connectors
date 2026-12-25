"""Governed search by meaning on Redis (and Valkey), through a RediSearch KNN query.

No live server. The client is a stub that answers the index listing and captures
the command the driver composed, following the style of the other command-
composition tests in this package.

The governance question this file exists to settle is unlike the one on any other
engine. ``FT.SEARCH`` has no key arguments, so the per-key checks the rest of this
driver relies on have nothing to check — which is exactly why the governed
command path refuses ``FT.SEARCH`` outright. What makes a vector search
governable is that a RediSearch index declares its own key prefixes, so the check
moves up a level: an index whose prefixes sit inside the policy's prefix cannot
return a document outside it, and an index that spans more is rejected rather
than narrowed.
"""

from __future__ import annotations

import asyncio
import struct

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

from datalic_redis.connector import RedisConnector, ValkeyConnector
from datalic_redis.vector_search import (
    SCORE_KIND,
    SCORE_KIND_DISTANCE,
    pack_vector,
)


# A Redis object is a key-prefix group — no database, no schema.
REVIEWS = ObjectRef(database="redis", name="reviews")
FIELDS = ["body", "tenant", "ssn", "embedding"]
QUERY = [0.5, -0.25]

# The tenant prefix the policy pins in most tests below.
TENANT_PREFIX = "tenant:acme:reviews:"
TENANT_FILTER = '{"key_prefix_template": ["tenant", "acme", "reviews"]}'
SUBJECT_FILTER = '{"key_prefix_template": ["tenant", ":subject", "reviews"]}'


def _index_info(prefixes: list[str], vector_field: str = "embedding") -> list:
    """An FT.INFO reply, in the flat shape the server actually returns."""
    return [
        "index_name",
        "ignored",
        "index_definition",
        ["key_type", "HASH", "prefixes", prefixes],
        "attributes",
        [
            ["identifier", "body", "attribute", "body", "type", "TEXT"],
            [
                "identifier",
                vector_field,
                "attribute",
                vector_field,
                "type",
                "VECTOR",
                "algorithm",
                "HNSW",
                "data_type",
                "FLOAT32",
                "dim",
                "2",
                "distance_metric",
                "COSINE",
            ],
        ],
        "num_docs",
        "3",
    ]


class _Client:
    """A Redis that answers the index listing and records what it was sent."""

    def __init__(self, indexes: dict[str, list], search_module: bool, reply) -> None:
        self._indexes = indexes
        self._search_module = search_module
        self._reply = reply
        self.sent: list = []
        self.listings = 0

    async def execute_command(self, *args):
        name = str(args[0]).upper()
        if name == "FT._LIST":
            if not self._search_module:
                raise RuntimeError("unknown command 'FT._LIST'")
            self.listings += 1
            return list(self._indexes)
        if name == "FT.INFO":
            return self._indexes[args[1]]
        self.sent = list(args)
        return self._reply


def _run(coro):
    return asyncio.new_event_loop().run_until_complete(coro)


def _connector(
    *,
    indexes: dict[str, list] | None = None,
    search_module: bool = True,
    reply=None,
    cls=RedisConnector,
):
    """A connector whose server is described by the arguments."""
    connector = cls({"host": "localhost"})
    connector._search_module = None
    connector._search_index_cache = None
    connector._client = _Client(  # type: ignore[assignment]
        {"reviews_idx": _index_info([TENANT_PREFIX])}
        if indexes is None
        else indexes,
        search_module,
        [0] if reply is None else reply,
    )
    return connector


def _policy(
    *,
    deny: tuple[str, ...] = (),
    masking: dict | None = None,
    row_filters: tuple[str, ...] = (TENANT_FILTER,),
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


def _compose(connector, policy, **kwargs) -> list:
    """Run the search and return the command it sent."""
    _run(
        connector.search_vector(
            REVIEWS, QUERY, policy, FIELDS, "embedding", **kwargs
        )
    )
    return connector._client.sent


# --- the capability is per server -------------------------------------------------------


def test_an_undetected_connection_reports_no_vector_capability():
    """The search module is optional and plain Redis is the common case.
    Promising a capability the server may not have produces a plan it cannot
    honour; promising none costs a fallback that still answers."""
    assert _connector().VECTOR_SEARCH_MODE == VECTOR_NONE


def test_a_server_without_the_search_module_reports_no_vector_capability():
    connector = _connector(search_module=False)
    _run(connector.detect_vector_search())
    assert connector.VECTOR_SEARCH_MODE == VECTOR_NONE


def test_a_server_with_the_search_module_corrects_the_shared_table_upward():
    """Upward is the only safe direction, and the reason db-core's table is
    conservative about Redis in the first place."""
    connector = _connector()
    _run(connector.detect_vector_search())
    assert connector.VECTOR_SEARCH_MODE == VECTOR_NATIVE


def test_valkey_gets_the_same_answer_from_the_same_code():
    """This package owns the valkey key, and the search module it needs is the
    same one."""
    connector = _connector(cls=ValkeyConnector)
    _run(connector.detect_vector_search())
    assert connector.VECTOR_SEARCH_MODE == VECTOR_NATIVE


def test_the_index_listing_is_asked_for_once_and_remembered():
    """Every index costs a description round trip, and an index is not created
    or dropped in the middle of a session."""
    connector = _connector()
    _run(connector.detect_vector_search())
    _run(connector.detect_vector_search())
    assert connector._client.listings == 1


def test_a_server_without_the_search_module_says_so_plainly():
    """Plain Redis does not know what FT.SEARCH is, and a command-not-found
    error does not tell a reader that."""
    with pytest.raises(VectorSearchUnsupported, match="search module is not loaded"):
        _run(
            _connector(search_module=False).search_vector(
                REVIEWS, QUERY, _policy(), FIELDS, "embedding"
            )
        )


def test_an_index_without_a_vector_field_cannot_answer():
    connector = _connector(
        indexes={"reviews_idx": _index_info([TENANT_PREFIX], vector_field="other")}
    )
    with pytest.raises(VectorSearchUnsupported, match="as a vector field"):
        _run(
            connector.search_vector(REVIEWS, QUERY, _policy(), FIELDS, "embedding")
        )


# --- governance -------------------------------------------------------------------------


def test_an_index_spanning_keys_outside_the_policy_prefix_refuses_the_search():
    """The governance story for this path. An index that reaches two tenants
    cannot be made to answer for one: a RETURN clause and a row limit do not
    undo which documents the ranking considered."""
    connector = _connector(indexes={"all_idx": _index_info(["reviews:"])})
    with pytest.raises(AccessDenied, match="spans keys outside"):
        _run(
            connector.search_vector(REVIEWS, QUERY, _policy(), FIELDS, "embedding")
        )


def test_an_index_confined_to_the_policy_prefix_is_the_one_chosen():
    connector = _connector(
        indexes={
            "all_idx": _index_info(["reviews:"]),
            "tenant_idx": _index_info([TENANT_PREFIX]),
        }
    )
    assert _compose(connector, _policy())[1] == "tenant_idx"


def test_a_subject_is_bound_into_the_key_prefix_the_index_must_sit_inside():
    connector = _connector()
    sent = _compose(
        connector, _policy(row_filters=(SUBJECT_FILTER,)), subject="acme"
    )
    assert sent[1] == "reviews_idx"


def test_a_subject_bound_to_another_tenant_finds_no_confined_index():
    """The prefix moves with the subject, so an index confined to one tenant
    stops being confined for another."""
    connector = _connector()
    with pytest.raises(AccessDenied, match="spans keys outside"):
        _run(
            connector.search_vector(
                REVIEWS,
                QUERY,
                _policy(row_filters=(SUBJECT_FILTER,)),
                FIELDS,
                "embedding",
                subject="globex",
            )
        )


def test_two_indexes_that_both_apply_refuse_rather_than_pick_one():
    """Picking one would silently decide which documents the answer came
    from."""
    connector = _connector(
        indexes={
            "a_idx": _index_info([TENANT_PREFIX]),
            "b_idx": _index_info([TENANT_PREFIX]),
        }
    )
    with pytest.raises(VectorSearchUnsupported, match="more than one search index"):
        _run(
            connector.search_vector(REVIEWS, QUERY, _policy(), FIELDS, "embedding")
        )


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


def test_a_denied_field_is_absent_from_the_return_clause():
    """An FT.SEARCH has a RETURN clause, so here a denied field genuinely can be
    kept out of the result — it is simply never named."""
    sent = _compose(_connector(), _policy(deny=("ssn",)))
    assert "ssn" not in sent
    assert "body" in sent


def test_the_embedding_field_is_not_returned():
    """The caller asked to rank by it, not to read it, and its stored value is a
    packed block of float bytes that means nothing to a reader."""
    sent = _compose(_connector(), _policy())
    returned = sent[sent.index("RETURN") + 2 : sent.index("DIALECT")]
    assert "embedding" not in returned
    assert "body" in returned


# --- what the command says -------------------------------------------------------------------


def test_the_query_carries_a_knn_clause_over_the_embedding_field():
    sent = _compose(_connector(), _policy())
    assert sent[0] == "FT.SEARCH"
    assert "KNN 20 @embedding" in sent[2]


def test_the_vector_is_bound_as_a_parameter_not_spliced_into_the_query():
    """A vector is binary; there is no text form of it that could go in a query
    string, and inventing one would be a way to put caller-shaped bytes there."""
    sent = _compose(_connector(), _policy())
    assert pack_vector(QUERY) in sent
    assert struct.pack("<2f", 0.5, -0.25) == pack_vector(QUERY)


def test_the_sort_is_ascending_because_this_is_a_distance():
    sent = _compose(_connector(), _policy())
    assert sent[sent.index("SORTBY") + 2] == "ASC"


def test_the_row_limit_is_clamped():
    sent = _compose(_connector(), _policy(), top_k=10_000)
    assert "KNN 200 @embedding" in sent[2]
    assert sent[sent.index("LIMIT") + 2] == 200


# --- the query vector -------------------------------------------------------------------------


def test_a_vector_holding_something_that_is_not_a_number_is_refused():
    """Checked before anything is composed, so the failure names the vector
    rather than whatever the server made of a bad parameter."""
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
    real = connector._client.execute_command

    async def execute_command(*args):
        if str(args[0]).upper().startswith("FT.S"):
            raise RuntimeError("Error parsing vector similarity query")
        return await real(*args)

    connector._client.execute_command = execute_command  # type: ignore[assignment]
    with pytest.raises(VectorSearchUnsupported, match="2 dimensions"):
        _run(
            connector.search_vector(REVIEWS, QUERY, _policy(), FIELDS, "embedding")
        )


# --- honesty about the result ---------------------------------------------------------------------


def test_the_result_says_it_is_ranked_by_meaning():
    response = _run(
        _connector().search_vector(REVIEWS, QUERY, _policy(), FIELDS, "embedding")
    )
    assert response.native_metadata[RESULT_MODE] == SEARCH_VECTOR
    assert response.native_metadata[RESULT_RANKED] is True


def test_the_result_says_its_score_is_a_distance_not_a_similarity():
    """RediSearch returns the KNN score as a distance — smaller is better. The
    search engines put a similarity in the same column, where bigger is better.
    A consumer that guessed would order the results backwards with no way to
    notice."""
    response = _run(
        _connector().search_vector(REVIEWS, QUERY, _policy(), FIELDS, "embedding")
    )
    assert response.native_metadata[SCORE_KIND] == SCORE_KIND_DISTANCE


def test_each_document_becomes_a_row_carrying_its_key_and_its_score():
    """The key is the document's identity, and a caller that wants to fetch or
    update the row needs it."""
    reply = [
        1,
        "tenant:acme:reviews:1",
        ["body", "my parcel was late", "__datalic_vector_distance", "0.14"],
    ]
    connector = _connector(reply=reply)
    response = _run(
        connector.search_vector(REVIEWS, QUERY, _policy(), FIELDS, "embedding")
    )
    assert response.rows == [
        {
            "key": "tenant:acme:reviews:1",
            "body": "my parcel was late",
            SCORE_COLUMN: 0.14,
        }
    ]
    assert SCORE_COLUMN in response.columns
