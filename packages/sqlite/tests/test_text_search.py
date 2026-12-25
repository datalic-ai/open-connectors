"""Governed text search on SQLite, against a real database file.

Nothing here is mocked. Each test seeds a real SQLite file, builds a real FTS5
companion table where the case calls for one, and runs the driver's own composition — because
the thing worth proving is that the search really is *inside* the policy scope,
not beside it.

What these pin, in order of how much they matter:

* a masked column never reaches the result, and is never matched against — a
  search that could test a masked value one letter at a time would leak it;
* a row filter applies to a search exactly as it does to a read;
* an object the policy denies is refused before any search runs;
* a fallback scan reports itself as unranked, and cannot claim otherwise;
* a search term containing a quote is a search term, not SQL.
"""

from __future__ import annotations

import sqlite3
import tempfile
import uuid
from pathlib import Path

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
    SEARCH_FALLBACK,
    SEARCH_NATIVE,
    SupportsTextSearch,
    text_search_mode,
)

from datalic_sqlite.connector import SQLiteConnector
from datalic_sqlite.text_search import fts5_phrase, sqlite_string_literal

pytestmark = pytest.mark.asyncio

TABLE = "tickets"


def _ref(database: str) -> ObjectRef:
    """The object's identity as this driver reports it.

    SQLite objects are two-level (database.table) and its "database name" is the
    file path — the connector takes ``database`` in its config as the path
    itself. So a grant that governs a SQLite table is keyed by the path, and a
    test that keyed it by a friendly name would be testing a policy the driver
    never matches.
    """
    return ObjectRef(database=database, name=TABLE)


def _workdir() -> Path:
    """A directory the SQLite driver is allowed to open a database in.

    The driver refuses a path outside the home directory or /tmp — a deliberate
    guard against being pointed at arbitrary files. pytest's tmp_path lives
    outside both on macOS, so the fixture works inside /tmp rather than relaxing
    the guard for tests.
    """
    return Path(tempfile.mkdtemp(dir="/tmp", prefix="datalic-search-"))


async def _connector(tmp_path: Path, *, indexed: bool) -> tuple[SQLiteConnector, str]:
    """Seed a real SQLite file and return a connected driver plus its name."""
    path = str(_workdir() / f"shop_{uuid.uuid4().hex[:6]}.db")
    database = path
    # Seeded with the stdlib driver, not through the connector: the connector is
    # read-only by design, which is the correct posture for a governed reader
    # and the wrong tool for laying out a fixture.
    seed = sqlite3.connect(path)
    seed.executescript(
        f"""
        CREATE TABLE {TABLE} (
            id INTEGER, subject TEXT, body TEXT, tenant TEXT, secret TEXT
        );
        INSERT INTO {TABLE} VALUES
            (1, 'delivery was late', 'the parcel arrived three days late', 'acme', 'aaa-111'),
            (2, 'great service', 'everything arrived on time', 'acme', 'bbb-222'),
            (3, 'late again', 'late delivery for the second time', 'globex', 'ccc-333');
        """
    )
    if indexed:
        # FTS5 matches against a companion virtual table, which a deployment
        # creates and keeps populated. This is that table.
        seed.executescript(
            f"""
            CREATE VIRTUAL TABLE {TABLE}_fts USING fts5(subject, body);
            INSERT INTO {TABLE}_fts(rowid, subject, body)
                SELECT rowid, subject, body FROM {TABLE};
            """
        )
    seed.commit()
    seed.close()

    connector = SQLiteConnector({"database_type": "sqlite", "path": path})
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


COLUMNS = ["id", "subject", "body", "tenant", "secret"]


# --- the port is wired -----------------------------------------------------------


async def test_the_connector_implements_the_search_port(tmp_path: Path) -> None:
    connector, _ = await _connector(tmp_path, indexed=False)
    try:
        assert isinstance(connector, SupportsTextSearch)
        assert text_search_mode("sqlite") == SEARCH_NATIVE
    finally:
        await connector.disconnect()


# --- governance ------------------------------------------------------------------


async def test_a_denied_column_never_appears_and_is_never_searched(tmp_path: Path) -> None:
    """The row comes back without the denied column, and cannot be found by it."""
    connector, database = await _connector(tmp_path, indexed=True)
    try:
        policy = _policy(database, deny=("secret",))
        response = await connector.search_text(
            _ref(database), "late", policy, COLUMNS
        )
        rows = list(response.rows)
        assert rows, "expected the indexed search to find something"
        for row in rows:
            assert "secret" not in row

        # And the denied value is not a way in: searching for it finds nothing,
        # rather than confirming which row holds it.
        response = await connector.search_text(
            _ref(database), "aaa-111", policy, COLUMNS
        )
        assert list(response.rows) == []
    finally:
        await connector.disconnect()


async def test_a_masked_column_comes_back_masked_and_is_not_matched(tmp_path: Path) -> None:
    """A masked value must not be recoverable one query at a time."""
    connector, database = await _connector(tmp_path, indexed=False)
    try:
        policy = _policy(database, masking={"secret": MaskStyle.REDACT})
        response = await connector.search_text(
            _ref(database), "late", policy, COLUMNS
        )
        rows = list(response.rows)
        assert rows
        for row in rows:
            assert row["secret"] != "aaa-111"

        # The mask is not searchable: asking for the real value finds nothing.
        response = await connector.search_text(
            _ref(database), "aaa-111", policy, COLUMNS
        )
        assert list(response.rows) == []
        assert "secret" not in response.native_metadata["search_matched_columns"]
    finally:
        await connector.disconnect()


async def test_a_row_filter_applies_to_a_search(tmp_path: Path) -> None:
    """Search is a read, and a read is filtered."""
    connector, database = await _connector(tmp_path, indexed=False)
    try:
        policy = _policy(database, row_filters=("tenant = 'acme'",))
        response = await connector.search_text(
            _ref(database), "late", policy, COLUMNS
        )
        tenants = {row["tenant"] for row in response.rows}
        assert tenants == {"acme"}
    finally:
        await connector.disconnect()


async def test_a_subject_templated_filter_binds(tmp_path: Path) -> None:
    connector, database = await _connector(tmp_path, indexed=False)
    try:
        policy = _policy(database, row_filters=("tenant = :subject",))
        response = await connector.search_text(
            _ref(database), "late", policy, COLUMNS, subject="globex"
        )
        tenants = {row["tenant"] for row in response.rows}
        assert tenants == {"globex"}
    finally:
        await connector.disconnect()


async def test_a_denied_object_is_refused_before_any_search_runs(tmp_path: Path) -> None:
    connector, database = await _connector(tmp_path, indexed=False)
    try:
        policy = AccessPolicy(objects={}, default_permission=Permission.NONE)
        with pytest.raises(AccessDenied):
            await connector.search_text(_ref(database), "late", policy, COLUMNS)
    finally:
        await connector.disconnect()


async def test_refuses_when_every_candidate_column_is_masked(tmp_path: Path) -> None:
    """Zero searchable columns is a refusal, not an empty result.

    An empty result reads as "nothing matched". The truth is that nothing was
    looked at, and those are different answers.
    """
    connector, database = await _connector(tmp_path, indexed=False)
    try:
        policy = _policy(
            database,
            masking={c: MaskStyle.REDACT for c in COLUMNS},
        )
        with pytest.raises(AccessDenied, match="no searchable column"):
            await connector.search_text(_ref(database), "late", policy, COLUMNS)
    finally:
        await connector.disconnect()


# --- ranked vs unranked, and saying which ---------------------------------------------


async def test_an_indexed_search_is_ranked_and_says_so(tmp_path: Path) -> None:
    connector, database = await _connector(tmp_path, indexed=True)
    try:
        response = await connector.search_text(
            _ref(database), "late delivery", _policy(database), COLUMNS
        )
        assert response.native_metadata[RESULT_MODE] == SEARCH_NATIVE
        assert response.native_metadata[RESULT_RANKED] is True
        rows = list(response.rows)
        assert rows
        scores = [row[SCORE_COLUMN] for row in rows]
        assert scores == sorted(scores, reverse=True)
    finally:
        await connector.disconnect()


async def test_a_scan_says_it_is_unranked(tmp_path: Path) -> None:
    """Without an index there is no relevance, and the result admits it."""
    connector, database = await _connector(tmp_path, indexed=False)
    try:
        response = await connector.search_text(
            _ref(database), "late", _policy(database), COLUMNS
        )
        assert response.native_metadata[RESULT_MODE] == SEARCH_FALLBACK
        assert response.native_metadata[RESULT_RANKED] is False
        assert response.native_metadata["search_score_column"] is None
        assert list(response.rows)
    finally:
        await connector.disconnect()


async def test_the_row_limit_holds(tmp_path: Path) -> None:
    connector, database = await _connector(tmp_path, indexed=False)
    try:
        response = await connector.search_text(
            _ref(database), "late", _policy(database), COLUMNS, top_k=1
        )
        assert len(list(response.rows)) == 1
    finally:
        await connector.disconnect()


# --- the search term is a value, not code -----------------------------------------------


def test_a_quote_in_a_term_is_escaped() -> None:
    assert sqlite_string_literal("o'brien") == "'o''brien'"


def test_a_term_is_a_phrase_not_fts5_query_syntax() -> None:
    """FTS5's MATCH argument is a query language, and a user's term is not.

    Symptom that motivated this: searching for the value "aaa-111" failed with
    "no such column: 111", because FTS5 read the hyphen as its NOT operator and
    the digits as a column reference. A search box must never drive the matcher.
    """
    assert fts5_phrase("aaa-111") == '"aaa-111"'
    assert fts5_phrase('say "hi"') == '"say ""hi"""'
    assert fts5_phrase("late OR early") == '"late OR early"' 


async def test_a_term_that_tries_to_break_out_is_just_a_term(tmp_path: Path) -> None:
    """A search box is untrusted input reaching a database.

    Symptom this guards against: the connector execute seam has no parameter
    channel, so the term is rendered as a literal by this driver. If that
    escaping were wrong, a search term would become SQL.
    """
    connector, database = await _connector(tmp_path, indexed=False)
    try:
        try:
            response = await connector.search_text(
                _ref(database), "'; DROP TABLE tickets; --", _policy(database), COLUMNS
            )
            assert list(response.rows) == []
        except ValueError as refusal:
            # A second, coarser guard also fires here: this driver refuses any
            # statement whose text contains a destructive keyword, and the term
            # put DROP TABLE into the text as a literal. That is a blunt check
            # and it costs a user who genuinely wants to search for the phrase
            # "drop table" — worth knowing — but it fails closed, which is the
            # right side to fail on.
            assert "read-only" in str(refusal).lower()
        # Either way, the table is still there. That is the property that matters.
        remaining = await connector.execute(f"SELECT count(*) AS n FROM {TABLE}")
        assert list(remaining.rows)[0]["n"] == 3
    finally:
        await connector.disconnect()


async def test_a_wildcard_in_a_term_does_not_match_everything(tmp_path: Path) -> None:
    """Searching for "%" must not return the whole table."""
    connector, database = await _connector(tmp_path, indexed=False)
    try:
        response = await connector.search_text(
            _ref(database), "%", _policy(database), COLUMNS
        )
        assert list(response.rows) == []
    finally:
        await connector.disconnect()
