"""Governed search by meaning on DuckDB, against a real database file.

Nothing here is mocked. Each test seeds a real DuckDB with real vectors and runs
the driver's own composition, because the thing worth proving is that the search
is *inside* the policy scope rather than beside it.

The vectors are hand-written and two-dimensional so every expectation can be
read off the page: this suite is about governance and honesty, and an opaque
1536-dimensional fixture would prove the same thing while making every failure
impossible to reason about. A row "about delivery" is one whose vector points
along the first axis, and a paraphrase is a vector pointing nearly the same way
while sharing none of the words — which is exactly the case lexical search
misses.

What these pin, in order of how much they matter:

* a paraphrase finds the row it means, sharing none of its words;
* a masked column never reaches the result;
* a denied or masked EMBEDDING column refuses the search outright, rather than
  ranking by something the caller may not read;
* a row filter applies to a search by meaning exactly as it does to a read;
* the result says its score is a distance, because smaller is better here and
  bigger is better on the lexical path that shares the column.
"""

from __future__ import annotations

import uuid
from pathlib import Path

import duckdb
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
    VectorSearchUnsupported,
    vector_search_mode,
)

from datalic_duckdb.connector import DuckDBConnector
from datalic_duckdb.vector_search import SCORE_KIND, SCORE_KIND_DISTANCE

pytestmark = pytest.mark.asyncio

TABLE = "reviews"
COLUMNS = ["id", "body", "tenant", "secret", "embedding"]

#: Two axes, so the fixture reads like prose. Anything near [1, 0] is about
#: delivery; anything near [0, 1] is about pricing.
ABOUT_DELIVERY = [1.0, 0.0]
ABOUT_PRICING = [0.0, 1.0]


def _ref(database: str) -> ObjectRef:
    return ObjectRef(database=database, schema="main", name=TABLE)


async def _connector(tmp_path: Path) -> tuple[DuckDBConnector, str]:
    """Seed a real DuckDB with embedded rows and return a connected driver."""
    database = f"shop_{uuid.uuid4().hex[:6]}"
    path = str(tmp_path / f"{database}.duckdb")
    seed = duckdb.connect(path)
    seed.execute(
        f"CREATE TABLE {TABLE} ("
        "id INTEGER, body VARCHAR, tenant VARCHAR, secret VARCHAR, "
        "embedding FLOAT[2])"
    )
    seed.execute(
        f"INSERT INTO {TABLE} VALUES "
        # Row 1 is about delivery and never uses the word.
        "(1, 'my parcel took three days longer than promised', 'acme', 'aaa-111', [0.99, 0.14]),"
        # Row 2 is about pricing.
        "(2, 'the price went up without warning', 'acme', 'bbb-222', [0.10, 0.99]),"
        # Row 3 is about delivery, for a different tenant.
        "(3, 'the courier never turned up', 'globex', 'ccc-333', [0.95, 0.30])"
    )
    seed.close()
    connector = DuckDBConnector(
        {"database_type": "duckdb", "path": path, "database": database}
    )
    await connector.connect()
    return connector, database


def _policy(
    database: str,
    *,
    deny: tuple[str, ...] = (),
    masking: dict | None = None,
    row_filters: tuple[str, ...] = (),
    permission: Permission = Permission.READ,
) -> AccessPolicy:
    return AccessPolicy(
        objects={
            _ref(database): ObjectPolicy(
                permission=permission,
                deny_columns=frozenset(deny),
                mask_columns=masking or {},
                row_filters=row_filters,
            )
        },
        default_permission=Permission.NONE,
    )


# --- the capability is declared, and corrected upward ------------------------------


async def test_the_driver_corrects_the_shared_table_upward(tmp_path: Path) -> None:
    """db-core declares duckdb as having no vector capability, because the
    shared table only knows about the vss extension — a per-build fact. The
    distance function is built in, so the driver knows better.

    Upward is the only direction that is safe: a control plane that promised a
    capability a connection lacked would produce plans it cannot honour, while
    one that under-promises costs a fallback that still answers.
    """
    connector, _ = await _connector(tmp_path)
    try:
        assert connector.VECTOR_SEARCH_MODE == VECTOR_NATIVE
        assert vector_search_mode("duckdb") == VECTOR_NATIVE
    finally:
        await connector.disconnect()


# --- it finds what it means ----------------------------------------------------------


async def test_a_paraphrase_finds_the_row_that_shares_none_of_its_words(
    tmp_path: Path,
) -> None:
    """The whole reason this card exists. Lexical search misses paraphrase, and
    paraphrase is how people type."""
    connector, database = await _connector(tmp_path)
    try:
        response = await connector.search_vector(
            _ref(database), ABOUT_DELIVERY, _policy(database), COLUMNS, "embedding"
        )
        rows = list(response.rows)
        assert rows, "expected the vector search to find something"
        # The nearest row is the one about a late parcel, which contains neither
        # "delivery" nor any word a lexical search for it would have matched.
        assert rows[0]["id"] == 1
        assert "deliver" not in rows[0]["body"]
        # And the row about pricing is last, not absent — it is further away,
        # not excluded.
        assert rows[-1]["id"] == 2
    finally:
        await connector.disconnect()


async def test_the_other_direction_finds_the_other_row(tmp_path: Path) -> None:
    connector, database = await _connector(tmp_path)
    try:
        response = await connector.search_vector(
            _ref(database), ABOUT_PRICING, _policy(database), COLUMNS, "embedding"
        )
        assert list(response.rows)[0]["id"] == 2
    finally:
        await connector.disconnect()


async def test_the_result_is_capped(tmp_path: Path) -> None:
    connector, database = await _connector(tmp_path)
    try:
        response = await connector.search_vector(
            _ref(database), ABOUT_DELIVERY, _policy(database), COLUMNS,
            "embedding", top_k=1,
        )
        assert len(list(response.rows)) == 1
    finally:
        await connector.disconnect()


# --- governance ------------------------------------------------------------------------


async def test_a_masked_column_comes_back_masked(tmp_path: Path) -> None:
    """The search runs inside the policy-scoped projection, so the mask applies
    by construction rather than by a second pass somebody could forget."""
    connector, database = await _connector(tmp_path)
    try:
        policy = _policy(database, masking={"secret": MaskStyle.REDACT})
        response = await connector.search_vector(
            _ref(database), ABOUT_DELIVERY, policy, COLUMNS, "embedding"
        )
        rows = list(response.rows)
        assert rows
        for row in rows:
            assert row["secret"] != "aaa-111"
            assert row["secret"] != "ccc-333"
    finally:
        await connector.disconnect()


async def test_a_denied_column_never_reaches_the_result(tmp_path: Path) -> None:
    connector, database = await _connector(tmp_path)
    try:
        policy = _policy(database, deny=("secret",))
        response = await connector.search_vector(
            _ref(database), ABOUT_DELIVERY, policy, COLUMNS, "embedding"
        )
        rows = list(response.rows)
        assert rows
        assert all("secret" not in row for row in rows)
    finally:
        await connector.disconnect()


async def test_a_row_filter_applies_to_a_search_by_meaning(tmp_path: Path) -> None:
    """A search is a read. It cannot become a way around a policy just because
    it is a different verb."""
    connector, database = await _connector(tmp_path)
    try:
        policy = _policy(database, row_filters=("tenant = 'acme'",))
        response = await connector.search_vector(
            _ref(database), ABOUT_DELIVERY, policy, COLUMNS, "embedding"
        )
        rows = list(response.rows)
        assert rows
        assert {row["tenant"] for row in rows} == {"acme"}
        # The globex row is about delivery and would otherwise rank second.
        assert all(row["id"] != 3 for row in rows)
    finally:
        await connector.disconnect()


async def test_a_denied_embedding_column_refuses_the_whole_search(
    tmp_path: Path,
) -> None:
    """Ranking rows by their distance in a column the caller may not read still
    tells them what is in it — the ordering is the information."""
    connector, database = await _connector(tmp_path)
    try:
        policy = _policy(database, deny=("embedding",))
        with pytest.raises(AccessDenied):
            await connector.search_vector(
                _ref(database), ABOUT_DELIVERY, policy, COLUMNS, "embedding"
            )
    finally:
        await connector.disconnect()


async def test_a_masked_embedding_column_refuses_the_whole_search(
    tmp_path: Path,
) -> None:
    """Either the values are real and the mask did nothing, or they are
    transformed and the distances are noise presented as relevance."""
    connector, database = await _connector(tmp_path)
    try:
        policy = _policy(database, masking={"embedding": MaskStyle.REDACT})
        with pytest.raises(AccessDenied):
            await connector.search_vector(
                _ref(database), ABOUT_DELIVERY, policy, COLUMNS, "embedding"
            )
    finally:
        await connector.disconnect()


async def test_a_denied_object_is_refused_before_any_search_runs(
    tmp_path: Path,
) -> None:
    connector, database = await _connector(tmp_path)
    try:
        policy = _policy(database, permission=Permission.NONE)
        with pytest.raises(AccessDenied):
            await connector.search_vector(
                _ref(database), ABOUT_DELIVERY, policy, COLUMNS, "embedding"
            )
    finally:
        await connector.disconnect()


# --- honesty about what came back --------------------------------------------------------


async def test_the_result_says_it_is_ranked_by_meaning(tmp_path: Path) -> None:
    connector, database = await _connector(tmp_path)
    try:
        response = await connector.search_vector(
            _ref(database), ABOUT_DELIVERY, _policy(database), COLUMNS, "embedding"
        )
        metadata = response.native_metadata
        assert metadata[RESULT_MODE] == SEARCH_VECTOR
        assert metadata[RESULT_RANKED] is True
    finally:
        await connector.disconnect()


async def test_the_result_says_its_score_is_a_distance(tmp_path: Path) -> None:
    """Smaller is better here, and bigger is better on the lexical path that
    shares this column. A consumer sorting a distance descending would put the
    least relevant rows on top with no way to notice."""
    connector, database = await _connector(tmp_path)
    try:
        response = await connector.search_vector(
            _ref(database), ABOUT_DELIVERY, _policy(database), COLUMNS, "embedding"
        )
        assert response.native_metadata[SCORE_KIND] == SCORE_KIND_DISTANCE
        rows = list(response.rows)
        scores = [row[SCORE_COLUMN] for row in rows]
        assert scores == sorted(scores), "nearest first means ascending distance"
    finally:
        await connector.disconnect()


# --- the query vector -----------------------------------------------------------------------


async def test_a_vector_of_the_wrong_width_says_what_to_fix(tmp_path: Path) -> None:
    """The commonest real mistake: embeddings from one model searched with a
    vector from another. The message names the width rather than surfacing a
    dialect error nobody outside this package can read."""
    connector, database = await _connector(tmp_path)
    try:
        with pytest.raises(VectorSearchUnsupported, match="dimensions"):
            await connector.search_vector(
                _ref(database), [1.0, 0.0, 0.0], _policy(database), COLUMNS,
                "embedding",
            )
    finally:
        await connector.disconnect()


async def test_a_vector_holding_something_that_is_not_a_number_is_refused(
    tmp_path: Path,
) -> None:
    """Checked before anything is composed, so the failure names the vector
    rather than whatever the dialect made of a bad literal."""
    connector, database = await _connector(tmp_path)
    try:
        with pytest.raises(ValueError, match="holds numbers"):
            await connector.search_vector(
                _ref(database), [1.0, "zero"], _policy(database), COLUMNS, "embedding"
            )
    finally:
        await connector.disconnect()
