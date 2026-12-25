"""Governed search by meaning on Snowflake, through its ``VECTOR`` type.

NOTHING HERE IS EXECUTED: no live Snowflake account is reachable, and none is
claimed. The statement is captured instead, because what is worth pinning is
what the driver *composes* — that the row filter is in the WHERE, that the
masked column is a mask expression and not the column, and above all that the
order is **descending**. A live-account test proves the function exists; it
does not prove any of that, because a passing query looks the same whether or
not the filter was there and a backwards ordering still returns rows.

The descending order is the reason this file exists in the shape it does.
Snowflake reports a cosine *similarity*, where bigger is better, while every
other vector driver in the platform reports a distance into the same column,
where smaller is better. Getting that backwards is invisible: the numbers stay
plausible and the only symptom is that the most relevant rows quietly stop
coming first.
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
    VectorSearchUnsupported,
)

from datalic_snowflake.connector import SnowflakeConnector
from datalic_snowflake.vector_search import (
    SCORE_KIND,
    SCORE_KIND_SIMILARITY,
    vector_literal,
)


REVIEWS = ObjectRef(database="shop", schema="public", name="reviews")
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


def _connector() -> SnowflakeConnector:
    """A connector that captures what it would have run."""
    connector = SnowflakeConnector({"database": "shop", "schema": "public"})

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


# --- the capability is declared, and corrects db-core upward ------------------------


def test_the_driver_corrects_the_shared_table_upward():
    """db-core declares snowflake conservatively because the shared table
    cannot see an account. The vector type and its comparison functions are
    part of the engine, so the driver knows better.

    Upward is the only direction that is safe: a control plane that promised a
    capability a connection lacked would produce plans it cannot honour.
    """
    assert _connector().VECTOR_SEARCH_MODE == VECTOR_NATIVE


# --- governance ---------------------------------------------------------------------


def test_a_denied_embedding_column_refuses_the_search():
    """Ranking rows by their similarity in a column the caller may not read
    still tells them what is in it — the ordering is the information."""
    with pytest.raises(AccessDenied):
        _run(
            _connector().search_vector(
                REVIEWS, QUERY, _policy(deny=("embedding",)), COLUMNS, "embedding"
            )
        )


def test_a_masked_embedding_column_refuses_the_search():
    """Either the values are real and the mask did nothing, or they are
    transformed and the scores are noise presented as relevance."""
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
    sql = _compose(
        _connector(), _policy(row_filters=("tenant = :subject",)), subject="acme"
    )
    assert "'acme'" in sql
    assert ":subject" not in sql


# --- what the statement says -----------------------------------------------------------


def test_the_comparison_is_cosine_similarity_and_the_order_is_descending():
    """Snowflake reports a similarity, where bigger is better, while every
    other vector driver reports a distance into the same column, where smaller
    is better. Ascending here would put the least relevant rows on top and
    still look like a working search."""
    sql = _compose(_connector(), _policy())
    assert 'VECTOR_COSINE_SIMILARITY("embedding", ' in sql
    assert f"ORDER BY {QUOTED_SCORE} DESC" in sql
    assert f"ORDER BY {QUOTED_SCORE} ASC" not in sql


def test_the_score_column_is_quoted_so_snowflake_keeps_its_name():
    """Snowflake folds unquoted identifiers to UPPERCASE. Unquoted, the score
    would come back under a name the metadata does not describe."""
    sql = _compose(_connector(), _policy())
    assert f"AS {QUOTED_SCORE}" in sql


def test_the_row_limit_is_clamped():
    sql = _compose(_connector(), _policy(), top_k=10_000)
    assert "LIMIT 200" in sql


def test_the_query_vector_carries_its_own_width_in_the_cast():
    """Snowflake needs the element type and the width in the cast, and the
    width comes from the vector rather than from a caller who might have a
    different one in mind."""
    assert vector_literal([1, 2.5]) == "[1.0,2.5]::VECTOR(FLOAT, 2)"


def test_a_vector_holding_something_that_is_not_a_number_is_refused():
    """Checked before anything is composed, so the failure names the vector
    rather than whatever Snowflake made of a bad literal."""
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
        raise RuntimeError("vector dimensions do not match")

    connector.execute = execute  # type: ignore[assignment]
    with pytest.raises(VectorSearchUnsupported, match="2 dimensions"):
        _run(
            connector.search_vector(REVIEWS, QUERY, _policy(), COLUMNS, "embedding")
        )


# --- honesty about the result -------------------------------------------------------------


def test_the_result_says_its_score_is_a_similarity_not_a_distance():
    """The one thing a consumer cannot work out for itself. Reported as a
    distance, the numbers would stay plausible and the only symptom would be
    that the most relevant rows quietly stopped coming first."""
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
    assert response.native_metadata[SCORE_KIND] == SCORE_KIND_SIMILARITY
    assert response.native_metadata[SCORE_KIND] != "distance"
