"""Governed search by meaning on PostgreSQL, through pgvector.

pgvector is an extension, so whether a connection can do this is a fact about
one database rather than about Postgres. These tests prove the parts that do not
need a server: the capability is reported per connection, the governance refuses
what it must, and the composed statement really does put the distance inside the
policy-scoped projection.

The statement is captured rather than executed, deliberately. What is worth
pinning here is what the driver *composes* — that the row filter is in the WHERE,
that the masked column is a mask expression and not the column, that the order is
ascending because a distance is not a score. A live-server test proves pgvector
works; it does not prove any of that, because a passing query looks the same
whether or not the filter was there.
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

from datalic_postgresql import PostgreSQLConnector
from datalic_postgresql.vector_search import (
    SCORE_KIND,
    SCORE_KIND_DISTANCE,
    vector_literal,
)


REVIEWS = ObjectRef(database="shop", schema="public", name="reviews")
COLUMNS = ["id", "body", "embedding", "tenant", "email"]
QUERY = [0.5, -0.25]


def _run(coro):
    return asyncio.new_event_loop().run_until_complete(coro)


class _Captured(Exception):
    """Carries the composed statement out of a connector that never connects."""

    def __init__(self, sql: str) -> None:
        super().__init__(sql)
        self.sql = sql


def _connector(*, pgvector: bool = True) -> PostgreSQLConnector:
    """A connector that reports pgvector and captures what it would run."""
    connector = PostgreSQLConnector({"database": "shop", "schema": "public"})
    # `has_pgvector` is derived from the detected extension version, which is
    # what `_on_connected` sets. Setting the version is how a test says "this
    # server has it" without standing one up.
    connector._pgvector_version = "0.7.0" if pgvector else None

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


def test_a_plain_postgres_connection_reports_no_vector_capability():
    """db-core declares postgresql as `none` for exactly this reason: whether
    pgvector is installed is a fact about one database."""
    assert _connector(pgvector=False).VECTOR_SEARCH_MODE == VECTOR_NONE


def test_a_pgvector_connection_corrects_it_upward():
    """Upward is the only safe direction. A control plane that promised a
    capability a connection lacked would produce plans it cannot honour."""
    assert _connector(pgvector=True).VECTOR_SEARCH_MODE == VECTOR_NATIVE


def test_a_connection_without_the_extension_refuses_before_composing_anything():
    """Saying so beats a syntax error naming an operator the reader has never
    heard of."""
    with pytest.raises(VectorSearchUnsupported, match="does not have the pgvector"):
        _run(
            _connector(pgvector=False).search_vector(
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
                _policy(masking={"embedding": MaskStyle.REDACT}),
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
    sql = _compose(
        _connector(), _policy(row_filters=("tenant = :subject",)), subject="acme"
    )
    assert "'acme'" in sql
    assert ":subject" not in sql


# --- what the statement says -----------------------------------------------------------


def test_the_distance_is_cosine_and_the_order_is_ascending():
    """Cosine because embedding models are compared that way, and fixed rather
    than chosen from whatever index exists — silently switching to L2 would
    reorder the results without changing anything a caller could see.

    Ascending because this is a distance: nearest is smallest.
    """
    sql = _compose(_connector(), _policy())
    assert '"embedding" <=>' in sql
    assert f"ORDER BY {SCORE_COLUMN} ASC" in sql


def test_the_row_limit_is_clamped():
    sql = _compose(_connector(), _policy(), top_k=10_000)
    assert "LIMIT 200" in sql


def test_the_query_vector_is_rendered_as_a_pgvector_literal():
    assert vector_literal([1, 2.5]) == "'[1.0,2.5]'::vector"


def test_a_vector_holding_something_that_is_not_a_number_is_refused():
    """Checked before anything is composed, so the failure names the vector
    rather than whatever Postgres made of a bad literal."""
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
        raise RuntimeError("expected 1536 dimensions, not 2")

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
