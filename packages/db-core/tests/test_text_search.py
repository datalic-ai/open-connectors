"""The text-search port: its vocabulary, its refusals, and its honesty rule.

These are pure tests — no engine, no driver. What they pin is the contract every
driver has to keep, and the two ways that contract can be broken quietly:

* a mode nobody recognises travelling out of this process, so a consumer cannot
  tell a ranked result from an unranked one;
* a result claiming to be ranked when it came from a scan.
"""

from __future__ import annotations

import pytest
from datalic_db_core import (
    AccessDenied,
    AccessPolicy,
    MaskStyle,
    ObjectPolicy,
    ObjectRef,
    Permission,
    RESULT_MATCHED_COLUMNS,
    RESULT_RANKED,
    SCORE_COLUMN,
    SEARCH_FALLBACK,
    SEARCH_MODES,
    SEARCH_NATIVE,
    SEARCH_NONE,
    check_search_mode,
    resolve_search_scope,
    search_metadata,
    search_text_unsupported,
    text_search_mode,
)

OBJ = ObjectRef(database="shop", schema="public", name="tickets")
COLUMNS = ["id", "subject", "body", "tenant", "secret"]


def _policy(**kwargs) -> AccessPolicy:
    return AccessPolicy(
        objects={OBJ: ObjectPolicy(permission=Permission.READ, **kwargs)},
        default_permission=Permission.NONE,
    )


# --- the vocabulary -------------------------------------------------------------


def test_every_mode_round_trips() -> None:
    for mode in SEARCH_MODES:
        assert check_search_mode(mode) == mode


def test_an_unknown_mode_raises() -> None:
    """A consumer that cannot place a mode cannot judge the result under it."""
    with pytest.raises(ValueError, match="unknown text-search mode"):
        check_search_mode("semantic-ish")


def test_the_declared_modes_cover_every_supported_database() -> None:
    """Every database the platform supports has an answer, and it is a valid one.

    A missing entry is not a crash — it falls back — but it is a database whose
    search behaviour nobody decided, which is how a scan ends up presented as
    search.
    """
    from datalic_db_core.text_search import _DECLARED_SEARCH_MODES

    for db_type, mode in _DECLARED_SEARCH_MODES.items():
        assert check_search_mode(mode) == mode, db_type


def test_an_unknown_database_falls_back_rather_than_claiming_an_index() -> None:
    assert text_search_mode("some-future-store") == SEARCH_FALLBACK


# --- the honesty rule ------------------------------------------------------------


def test_a_native_result_may_be_ranked() -> None:
    meta = search_metadata(
        mode=SEARCH_NATIVE, ranked=True, matched_columns=["subject"], obj=OBJ
    )
    assert meta[RESULT_RANKED] is True
    assert meta["search_score_column"] == SCORE_COLUMN
    assert meta[RESULT_MATCHED_COLUMNS] == ["subject"]
    assert meta["search_object"] == "shop.public.tickets"


def test_a_fallback_result_cannot_claim_to_be_ranked() -> None:
    """A scan has no relevance signal. Saying otherwise is the whole failure."""
    with pytest.raises(ValueError, match="cannot be ranked"):
        search_metadata(mode=SEARCH_FALLBACK, ranked=True, matched_columns=["subject"])


def test_a_fallback_result_reports_no_score_column() -> None:
    meta = search_metadata(
        mode=SEARCH_FALLBACK, ranked=False, matched_columns=["subject"]
    )
    assert meta[RESULT_RANKED] is False
    assert meta["search_score_column"] is None


def test_a_connection_that_cannot_search_must_raise_not_answer() -> None:
    with pytest.raises(ValueError, match="must raise"):
        search_metadata(mode=SEARCH_NONE, ranked=False, matched_columns=[])


# --- the default ------------------------------------------------------------------


@pytest.mark.asyncio
async def test_the_port_default_raises_and_names_the_database() -> None:
    """A driver that has not implemented search says so loudly."""
    with pytest.raises(NotImplementedError, match="influxdb"):
        await search_text_unsupported("influxdb")


# --- the governed column resolution ------------------------------------------------


def test_a_masked_column_is_visible_but_not_searchable() -> None:
    """The row shows the mask; the query never matches against the real value.

    Matching a term against a masked value would leak it one yes-or-no answer at
    a time, which is a slower version of not masking it at all.
    """
    scope = resolve_search_scope(
        _policy(mask_columns={"secret": MaskStyle.REDACT}),
        OBJ,
        COLUMNS,
        supported_masks=frozenset(MaskStyle),
    )
    assert "secret" in scope.visible_columns
    assert "secret" not in scope.search_columns


def test_a_denied_column_is_neither_visible_nor_searchable() -> None:
    scope = resolve_search_scope(
        _policy(deny_columns=frozenset({"secret"})), OBJ, COLUMNS
    )
    assert "secret" not in scope.visible_columns
    assert "secret" not in scope.search_columns


def test_a_requested_column_outside_the_visible_set_is_dropped() -> None:
    """The caller named a column it may not see; search what it may."""
    scope = resolve_search_scope(
        _policy(deny_columns=frozenset({"secret"})),
        OBJ,
        COLUMNS,
        ["subject", "secret"],
    )
    assert scope.search_columns == ("subject",)


def test_zero_searchable_columns_is_a_refusal_not_an_empty_result() -> None:
    """An empty result reads as "nothing matched". Nothing was looked at."""
    with pytest.raises(AccessDenied, match="no searchable column"):
        resolve_search_scope(
            _policy(mask_columns={c: MaskStyle.REDACT for c in COLUMNS}),
            OBJ,
            COLUMNS,
            supported_masks=frozenset(MaskStyle),
        )


def test_a_denied_object_is_refused_before_any_column_is_considered() -> None:
    with pytest.raises(AccessDenied):
        resolve_search_scope(
            AccessPolicy(objects={}, default_permission=Permission.NONE), OBJ, COLUMNS
        )


def test_the_row_filters_travel_with_the_scope() -> None:
    """A search is a read, so the read's filters come with it."""
    scope = resolve_search_scope(
        _policy(row_filters=("tenant = :subject",)), OBJ, COLUMNS
    )
    assert scope.row_filters == ("tenant = :subject",)
