"""Governed search by meaning on Oracle, through the 23ai ``VECTOR`` type.

The vector type arrived in 23ai, so whether a connection can do this is a fact
about one server rather than about Oracle. These tests prove the parts that do
not need a server: the capability is reported per connection, the governance
refuses what it must, and the composed statement really does put the distance
inside the policy-scoped projection.

The statement is captured rather than executed, deliberately. NOTHING HERE IS
EXECUTED: no live Oracle server is reachable, and none is claimed. What is worth
pinning is what the driver *composes* — that the row filter is in the WHERE,
that the masked column is a mask expression and not the column, that the order
is ascending because a distance is not a score, and that the row cap is spelled
the way Oracle spells it. A live-server test proves 23ai works; it does not
prove any of that, because a passing query looks the same whether or not the
filter was there.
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
    SCORE_COLUMN,
    SEARCH_VECTOR,
    VECTOR_NATIVE,
    VECTOR_NONE,
    VectorSearchUnsupported,
)

from datalic_oracle.connector import OracleConnector
from datalic_oracle.vector_search import (
    SCORE_KIND,
    SCORE_KIND_DISTANCE,
    vector_literal,
)


REVIEWS = ObjectRef(database="shop", schema="shop", name="reviews")
COLUMNS = ["id", "body", "embedding", "tenant", "email"]
QUERY = [0.5, -0.25]
QUOTED_SCORE = f'"{SCORE_COLUMN}"'


def _run(coro):
    return asyncio.new_event_loop().run_until_complete(coro)


class _Captured(Exception):
    """Carries the composed statement out of a connector that never connects."""

    def __init__(self, sql: str) -> None:
        super().__init__(sql)
        self.sql = sql


def _connector(*, vectors: bool = True) -> OracleConnector:
    """A connector with a settled detection result that captures what it runs."""
    connector = OracleConnector({"database": "shop"})
    # Detection is asked once per connection and remembered. Setting the
    # remembered answer is how a test says "this server is 23ai" without
    # standing one up.
    connector._datalic_vector_available = vectors

    async def execute(sql, *args, **kwargs):
        raise _Captured(sql)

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


def _compose(connector, policy, **kwargs) -> str:
    """Run the search and return the statement it would have executed."""
    try:
        _run(
            connector.search_vector(
                REVIEWS, QUERY, policy, COLUMNS, "embedding", **kwargs
            )
        )
    except VectorSearchUnsupported as exc:
        cause = exc.__cause__
        if isinstance(cause, _Captured):
            return cause.sql
        raise
    raise AssertionError("the connector did not execute anything")


# --- the capability is per connection, and corrects db-core upward ------------------


def test_a_connection_nobody_has_probed_reports_no_vector_capability():
    """db-core declares oracle as `none` for exactly this reason: the vector
    type arrived in 23ai, and most Oracle estates are older. Before anyone has
    asked the server, the honest answer is "not as far as I know"."""
    assert OracleConnector({"database": "shop"}).VECTOR_SEARCH_MODE == VECTOR_NONE


def test_a_server_without_the_vector_type_reports_no_vector_capability():
    assert _connector(vectors=False).VECTOR_SEARCH_MODE == VECTOR_NONE


def test_a_twenty_three_ai_server_corrects_it_upward():
    """Upward is the only safe direction. A control plane that promised a
    capability a connection lacked would produce plans it cannot honour."""
    assert _connector(vectors=True).VECTOR_SEARCH_MODE == VECTOR_NATIVE


def test_a_server_without_the_vector_type_refuses_before_composing_anything():
    """Saying so beats a syntax error naming a function the reader's server has
    never heard of."""
    with pytest.raises(VectorSearchUnsupported, match="23ai"):
        _run(
            _connector(vectors=False).search_vector(
                REVIEWS, QUERY, _policy(), COLUMNS, "embedding"
            )
        )


# --- governance ---------------------------------------------------------------------


def test_a_denied_embedding_column_refuses_the_search():
    """Ranking rows by their distance in a column the caller may not read still
    tells them what is in it — the ordering is the information."""
    with pytest.raises(AccessDenied):
        _run(
            _connector().search_vector(
                REVIEWS, QUERY, _policy(deny=("embedding",)), COLUMNS, "embedding"
            )
        )


def test_a_masked_embedding_column_refuses_the_search():
    """Either the values are real and the mask did nothing, or they are
    transformed and the distances are noise presented as relevance."""
    with pytest.raises(AccessDenied):
        _run(
            _connector().search_vector(
                REVIEWS,
                QUERY,
                _policy(masking={"embedding": MaskStyle.HASH}),
                COLUMNS,
                "embedding",
            )
        )


def test_a_denied_object_refuses_the_search():
    with pytest.raises(AccessDenied):
        _run(
            _connector().search_vector(
                REVIEWS, QUERY, _policy(permission=Permission.NONE), COLUMNS,
                "embedding",
            )
        )


def test_a_denied_column_is_not_in_the_projection():
    sql = _compose(_connector(), _policy(deny=("email",)))
    assert '"email"' not in sql
    assert '"body"' in sql


def test_a_masked_column_is_projected_as_its_mask_not_as_itself():
    """The mask is composed into the same statement, so it cannot be forgotten
    by a second pass that never runs."""
    sql = _compose(_connector(), _policy(masking={"email": MaskStyle.REDACT}))
    assert "'***' AS \"email\"" in sql


def test_a_row_filter_lands_in_the_where():
    sql = _compose(_connector(), _policy(row_filters=("tenant = 'acme'",)))
    assert "(tenant = 'acme')" in sql


def test_a_subject_is_bound_into_the_row_filter():
    """Critical on Oracle, whose own bind syntax is `:name`: a residual
    `:subject` token would reach the driver as an unbound bind variable."""
    sql = _compose(
        _connector(), _policy(row_filters=("tenant = :subject",)), subject="acme"
    )
    assert "'acme'" in sql
    assert ":subject" not in sql


# --- what the statement says -----------------------------------------------------------


def test_the_distance_is_cosine_and_the_order_is_ascending():
    """Cosine because embedding models are compared that way, and fixed rather
    than taken from whatever vector index exists — silently switching to
    Euclidean would reorder the results without changing anything a caller
    could see.

    Ascending because this is a distance: nearest is smallest.
    """
    sql = _compose(_connector(), _policy())
    assert 'VECTOR_DISTANCE("embedding", ' in sql
    assert ", COSINE)" in sql
    assert f"ORDER BY {QUOTED_SCORE} ASC" in sql


def test_the_score_column_is_quoted_so_oracle_keeps_its_name():
    """Oracle's unquoted identifiers must start with a letter, and this one
    starts with an underscore. Unquoted the statement will not parse; quoted,
    the name survives the round trip and matches what the metadata promises."""
    sql = _compose(_connector(), _policy())
    assert f"AS {QUOTED_SCORE}" in sql
    assert f"AS {SCORE_COLUMN} " not in sql


def test_the_row_limit_is_clamped_the_way_oracle_spells_it():
    """Oracle has no LIMIT, and ROWNUM is not a substitute: it is assigned
    before the ORDER BY runs, so it would cap an arbitrary set of rows and then
    sort those."""
    sql = _compose(_connector(), _policy(), top_k=10_000)
    assert "FETCH FIRST 200 ROWS ONLY" in sql
    assert "ROWNUM" not in sql


def test_the_query_vector_is_rendered_as_an_oracle_vector_constructor():
    assert vector_literal([1, 2.5]) == "VECTOR('[1.0,2.5]')"


def test_a_vector_holding_something_that_is_not_a_number_is_refused():
    """Checked before anything is composed, so the failure names the vector
    rather than whatever Oracle made of a bad literal."""
    with pytest.raises(ValueError, match="holds numbers"):
        _run(
            _connector().search_vector(
                REVIEWS, [1.0, "two"], _policy(), COLUMNS, "embedding"
            )
        )


def test_a_failure_names_the_width_to_check():
    """The commonest real mistake: embeddings from one model searched with a
    vector from another."""
    connector = _connector()

    async def execute(sql, *args, **kwargs):
        raise RuntimeError("ORA-51803: vector dimension count must match")

    connector.execute = execute  # type: ignore[assignment]
    with pytest.raises(VectorSearchUnsupported, match="2 dimensions"):
        _run(
            connector.search_vector(REVIEWS, QUERY, _policy(), COLUMNS, "embedding")
        )


# --- honesty about the result -------------------------------------------------------------


def test_the_result_says_what_it_is():
    connector = _connector()

    class _Response:
        native_metadata: dict = {}
        rows: list = []

    async def execute(sql, *args, **kwargs):
        return _Response()

    connector.execute = execute  # type: ignore[assignment]
    response = _run(
        connector.search_vector(REVIEWS, QUERY, _policy(), COLUMNS, "embedding")
    )
    assert response.native_metadata["search_mode"] == SEARCH_VECTOR
    assert response.native_metadata["search_ranked"] is True
    assert response.native_metadata[SCORE_KIND] == SCORE_KIND_DISTANCE
