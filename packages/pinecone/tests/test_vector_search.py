"""Search by meaning on Pinecone: the raw typed path, and the governed one.

The first class covers ``vector_search`` — the typed convenience wrapper that
takes a caller-supplied filter and runs it. Everything after it covers
``search_vector``, which takes an access policy instead and composes the
policy's own filter into the query.

The governed half is worth reading for one Pinecone-specific reason. Every other
vector store in this repo can be handed a projection and will withhold the
hidden fields server-side. Pinecone cannot: ``include_metadata`` is
all-or-nothing, so the hidden values do cross the network and are stripped at
the row-building seam instead. The tests below pin that the strip happens; they
cannot pin that the value never travelled, because it does.

What the governed tests pin, in order of how much they matter:

* a denied or masked embedding refuses the whole search;
* the policy's row filter reaches the index as a native metadata filter, so
  hidden records are never ranked and never counted against the requested k;
* a filter shape Pinecone cannot express refuses the search instead of running
  it unfiltered;
* the score is labelled from the index's own metric — a similarity on cosine,
  a distance on euclidean — never assumed.
"""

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
from datalic_pinecone.vector_search import SCORE_KIND

from tests.fakes import (
    FakeIndex,
    FakePinecone,
    POD_MODEL,
    SERVERLESS_MODEL,
    make_connector,
)


def _run(coro):
    return asyncio.new_event_loop().run_until_complete(coro)


_MATCHES = [
    {"id": "a", "score": 0.9, "metadata": {"brand": "acme"}},
]


def _conn():
    pc = FakePinecone(
        [SERVERLESS_MODEL], data={"products": FakeIndex(matches=_MATCHES)}
    )
    return make_connector(pc), pc


class TestVectorSearch:
    def test_wraps_query_op(self):
        conn, pc = _conn()
        response = _run(conn.vector_search("products", [0.1, 0.2, 0.3, 0.4], top_k=3))
        _, kwargs = pc.data["products"].calls[-1]
        assert kwargs["top_k"] == 3
        assert kwargs["vector"] == [0.1, 0.2, 0.3, 0.4]
        assert response.rows[0]["id"] == "a"
        assert response.rows[0]["score_kind"] == "similarity"

    def test_filter_passthrough(self):
        conn, pc = _conn()
        _run(conn.vector_search(
            "products", [0.1, 0.2, 0.3, 0.4],
            filter={"brand": {"$eq": "acme"}},
        ))
        _, kwargs = pc.data["products"].calls[-1]
        assert kwargs["filter"] == {"brand": {"$eq": "acme"}}

    def test_collection_accepts_namespace_form(self):
        conn, pc = _conn()
        _run(conn.vector_search("products/articles", [0.1, 0.2, 0.3, 0.4]))
        _, kwargs = pc.data["products"].calls[-1]
        assert kwargs["namespace"] == "articles"


# ---------------------------------------------------------------------------
# The governed path: search_vector under an access policy
# ---------------------------------------------------------------------------

PRODUCTS = ObjectRef(database="pinecone", name="products")
ARTICLES_NS = ObjectRef(database="pinecone", name="articles", schema="products")

#: How the index is described above the driver: the record id, the embedding,
#: and the metadata fields sampling found.
FIELDS = ["id", "values", "brand", "price", "tenant_id"]

QUERY = [0.1, 0.2, 0.3, 0.4]

_GOVERNED_MATCHES = [
    {"id": "a", "score": 0.9, "metadata": {"brand": "acme", "tenant_id": "t1"}},
]


def _governed_conn(model=SERVERLESS_MODEL, index_name="products"):
    pc = FakePinecone(
        [model], data={index_name: FakeIndex(matches=_GOVERNED_MATCHES)}
    )
    return make_connector(pc), pc


def _policy(obj=PRODUCTS, *, permission=Permission.READ, **kwargs):
    return AccessPolicy(objects={obj: ObjectPolicy(permission=permission, **kwargs)})


def _last_query(pc, index_name="products"):
    for name, kwargs in reversed(pc.data[index_name].calls):
        if name == "query":
            return kwargs
    raise AssertionError(f"no query call; calls: {pc.data[index_name].calls}")


def _queried(pc, index_name="products"):
    return any(name == "query" for name, _ in pc.data[index_name].calls)


def _search(conn, policy, obj=PRODUCTS, **kwargs):
    return _run(conn.search_vector(obj, QUERY, policy, FIELDS, "values", **kwargs))


# --- the capability, and the raw path it sits beside ---------------------------------


def test_the_raw_typed_vector_search_still_satisfies_its_protocol():
    """The governed path is an addition, not a replacement. A consumer gating on
    the raw protocol must keep working, or every caller of it breaks at once."""
    conn, _ = _governed_conn()
    assert isinstance(conn, SupportsVectorSearch)


def test_the_driver_declares_that_it_searches_by_meaning_natively():
    conn, _ = _governed_conn()
    assert conn.VECTOR_SEARCH_MODE == VECTOR_NATIVE


# --- refusals that protect the embedding itself ---------------------------------------


def test_a_denied_embedding_field_refuses_the_search():
    """Ranking records by their distance in a vector the caller may not read
    still tells them what is in it — the ordering is the information."""
    conn, pc = _governed_conn()
    with pytest.raises(AccessDenied):
        _search(conn, _policy(deny_columns=frozenset({"values"})))
    assert not _queried(pc)


def test_a_masked_embedding_field_refuses_the_search():
    """Either the values are real and the mask did nothing, or they are
    transformed and the distances are noise presented as relevance."""
    conn, pc = _governed_conn()
    with pytest.raises(AccessDenied):
        _search(conn, _policy(mask_columns={"values": MaskStyle.REDACT}))
    assert not _queried(pc)


def test_a_denied_object_is_refused_before_any_search_runs():
    """A search is a read. It cannot become a way around a policy just because
    it is a different verb."""
    conn, pc = _governed_conn()
    with pytest.raises(AccessDenied):
        _search(conn, _policy(permission=Permission.NONE))
    assert not _queried(pc)


def test_a_policy_hiding_the_record_id_refuses_the_search():
    """Every Pinecone read is id-addressed and every row carries the record id.
    Half-enforcing would hand back the value the policy hides."""
    conn, _ = _governed_conn()
    with pytest.raises(AccessDenied, match="id"):
        _search(conn, _policy(deny_columns=frozenset({"id"})))


# --- governance of what comes back -----------------------------------------------------


def test_a_denied_field_is_absent_from_every_result_row():
    """Pinecone has no server-side metadata projection, so this strip inside the
    driver is where the mask is actually enforced — the hidden value did cross
    the network and must not cross this seam."""
    conn, _ = _governed_conn()
    response = _search(conn, _policy(deny_columns=frozenset({"brand"})))
    assert response.rows
    assert all("brand" not in row for row in response.rows)
    assert response.rows[0]["tenant_id"] == "t1"


def test_the_search_never_asks_for_the_raw_vectors_back():
    """An embedding is not maskable content, and the policy has no way to grant
    it."""
    conn, pc = _governed_conn()
    _search(conn, _policy())
    assert _last_query(pc)["include_values"] is False


def test_a_row_filter_is_compiled_into_the_engines_own_filter():
    """Inside the query, not after it: Pinecone ranks and then truncates to
    top_k, so a filter applied to the returned matches would quietly return
    fewer rows than asked for while the records the caller was entitled to sat
    just outside the k."""
    conn, pc = _governed_conn()
    _search(conn, _policy(row_filters=('{"tenant_id": {"$eq": "t1"}}',)))
    assert _last_query(pc)["filter"] == {"tenant_id": {"$eq": "t1"}}


def test_two_row_filters_are_combined_so_neither_can_widen_the_other():
    conn, pc = _governed_conn()
    _search(conn, _policy(row_filters=(
        '{"tenant_id": {"$eq": "t1"}}',
        '{"price": {"$lt": 100}}',
    )))
    assert _last_query(pc)["filter"] == {"$and": [
        {"tenant_id": {"$eq": "t1"}},
        {"price": {"$lt": 100}},
    ]}


def test_a_filter_shape_pinecone_cannot_express_refuses_the_search():
    """A metadata filter is a JSON object. Something that is not one cannot be
    enforced, and dropping it would run the search unfiltered — the one outcome
    worse than refusing."""
    conn, pc = _governed_conn()
    with pytest.raises(AccessDenied):
        _search(conn, _policy(row_filters=("tenant_id = 't1'",)))
    assert not _queried(pc)


def test_the_subject_is_bound_into_a_templated_filter():
    """The tenant value comes from the verified caller identity, never from
    model-generated input, and is substituted as a value rather than into the
    text of the filter."""
    conn, pc = _governed_conn()
    _search(
        conn,
        _policy(row_filters=('{"tenant_id": {"$eq": ":subject"}}',)),
        subject="t-42",
    )
    assert _last_query(pc)["filter"] == {"tenant_id": {"$eq": "t-42"}}


def test_a_templated_filter_with_no_subject_refuses_the_search():
    conn, pc = _governed_conn()
    with pytest.raises(AccessDenied):
        _search(conn, _policy(row_filters=('{"tenant_id": {"$eq": ":subject"}}',)))
    assert not _queried(pc)


def test_a_namespace_entry_is_searched_inside_its_namespace():
    """A namespace is a grain the policy can address, so a search of one must
    not reach the rest of the index."""
    conn, pc = _governed_conn()
    _search(conn, _policy(obj=ARTICLES_NS), obj=ARTICLES_NS)
    assert _last_query(pc)["namespace"] == "articles"


# --- the shape of the request ------------------------------------------------------------


def test_the_requested_row_count_is_clamped_before_it_reaches_the_engine():
    """An unbounded search is a full index read wearing a search's clothes."""
    conn, pc = _governed_conn()
    _search(conn, _policy(), top_k=10_000)
    assert _last_query(pc)["top_k"] == 200


def test_a_vector_holding_something_that_is_not_a_number_is_refused():
    """Checked before anything is composed, so the failure names the vector
    rather than whatever the engine made of a bad element."""
    conn, _ = _governed_conn()
    with pytest.raises(ValueError, match="holds numbers"):
        _run(conn.search_vector(
            PRODUCTS, [0.1, "zero", 0.3, 0.4], _policy(), FIELDS, "values"
        ))


# --- honesty about what came back ----------------------------------------------------------


def test_the_result_says_it_is_ranked_by_meaning():
    conn, _ = _governed_conn()
    response = _search(conn, _policy())
    assert response.native_metadata[RESULT_MODE] == SEARCH_VECTOR
    assert response.native_metadata[RESULT_RANKED] is True


def test_the_result_says_its_score_is_a_similarity_on_a_cosine_index():
    """Cosine and dotproduct return a similarity: bigger is nearer, the opposite
    of the squared distance a euclidean index returns through the same driver."""
    conn, _ = _governed_conn()
    response = _search(conn, _policy())
    assert response.native_metadata[SCORE_KIND] == "similarity"
    assert response.rows[0][SCORE_COLUMN] == 0.9


def test_the_result_says_its_score_is_a_distance_on_a_euclidean_index():
    """Read off the index's configured metric rather than assumed — the same
    driver returns both kinds depending on how the index was made. A consumer
    sorting the wrong way puts the least relevant records on top with no way to
    notice."""
    conn, _ = _governed_conn(POD_MODEL, index_name="legacy")
    legacy = ObjectRef(database="pinecone", name="legacy")
    response = _run(
        conn.search_vector(legacy, QUERY, _policy(obj=legacy), FIELDS, "values")
    )
    assert response.native_metadata[SCORE_KIND] == "distance"
