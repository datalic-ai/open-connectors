"""Governed search by meaning on SQLite, through the sqlite-vec extension.

sqlite-vec is a loadable extension, so whether a connection can do this is a
fact about one build of SQLite rather than about SQLite. These tests prove the
parts that do not need the extension present: the capability is reported per
connection, the governance refuses what it must, and the composed statement
really does put the distance inside the policy-scoped projection.

The statement is captured rather than executed, deliberately. What is worth
pinning here is what the driver *composes* — that the row filter is in the WHERE,
that the masked column is a mask expression and not the column, that the order is
ascending because a distance is not a score. A run against a build that happens
to have the extension proves sqlite-vec works; it does not prove any of that,
because a passing query looks the same whether or not the filter was there.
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

from datalic_sqlite.connector import SQLiteConnector
from datalic_sqlite.vector_search import (
    SCORE_KIND,
    SCORE_KIND_DISTANCE,
    vector_literal,
)


# A SQLite object is two-level (database.table), and the driver's "database
# name" is the file itself — a grant keyed by a friendly name is a grant this
# driver never matches.
REVIEWS = ObjectRef(database="/tmp/shop.db", name="reviews")
COLUMNS = ["id", "body", "embedding", "tenant", "email"]
QUERY = [0.5, -0.25]


def _run(coro):
    return asyncio.new_event_loop().run_until_complete(coro)


class _Captured(Exception):
    """Carries the composed statement out of a connector that never connects."""

    def __init__(self, sql: str) -> None:
        super().__init__(sql)
        self.sql = sql


def _connector(*, sqlite_vec: bool = True) -> SQLiteConnector:
    """A connector with a settled detection result that captures what it runs."""
    connector = SQLiteConnector({"database": "/tmp/shop.db"})
    # Detection is asked once per connection and remembered. Setting the
    # remembered answer is how a test says "this build has the extension"
    # without shipping a shared library into the suite.
    connector._datalic_vec_available = sqlite_vec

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
    """db-core declares sqlite as `none` for exactly this reason: whether the
    sqlite-vec extension loads is a fact about one build. Before anyone has
    asked the engine, the honest answer is "not as far as I know"."""
    connector = SQLiteConnector({"database": "/tmp/shop.db"})
    assert connector.VECTOR_SEARCH_MODE == VECTOR_NONE


def test_a_build_without_the_extension_reports_no_vector_capability():
    assert _connector(sqlite_vec=False).VECTOR_SEARCH_MODE == VECTOR_NONE


def test_a_build_with_the_extension_corrects_it_upward():
    """Upward is the only safe direction. A control plane that promised a
    capability a connection lacked would produce plans it cannot honour."""
    assert _connector(sqlite_vec=True).VECTOR_SEARCH_MODE == VECTOR_NATIVE


def test_a_build_without_the_extension_refuses_rather_than_searching_by_words():
    """A caller told this connection cannot search by meaning can run the word
    search and say which one it ran. A caller handed a word-search result
    labelled as a search by meaning learns nothing and believes something
    false."""
    with pytest.raises(VectorSearchUnsupported, match="sqlite-vec"):
        _run(
            _connector(sqlite_vec=False).search_vector(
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
    """Cosine because embedding models are compared that way. Ascending because
    this is a distance: nearest is smallest."""
    sql = _compose(_connector(), _policy())
    assert 'vec_distance_cosine("embedding", ' in sql
    assert f"ORDER BY {SCORE_COLUMN} ASC" in sql


def test_the_row_limit_is_clamped():
    sql = _compose(_connector(), _policy(), top_k=10_000)
    assert "LIMIT 200" in sql


def test_the_query_vector_is_rendered_as_a_json_array_literal():
    """sqlite-vec reads a vector out of a text value holding JSON."""
    assert vector_literal([1, 2.5]) == "'[1.0,2.5]'"


def test_a_vector_holding_something_that_is_not_a_number_is_refused():
    """Checked before anything is composed, so the failure names the vector
    rather than whatever SQLite made of a bad literal."""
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
        raise RuntimeError("vector dimension mismatch")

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
