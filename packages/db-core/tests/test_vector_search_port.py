"""Searching by meaning, under the same policy as searching by words.

What this pins:

* the capability tokens are a closed vocabulary, and an unknown one raises
  rather than travelling to a planner that cannot read it;
* a hybrid mode is derived, never declared on its own — an engine can only
  combine what it can produce;
* a vector search over a denied embedding column is refused, because the
  ordering is the information;
* a vector search over a *masked* embedding column is refused, because a masked
  embedding is not a privacy control but a broken one;
* a result mode that ranks by meaning cannot claim to be unranked;
* a driver that has not implemented the port refuses, and points at the fallback
  that works.
"""

import asyncio

import pytest

from datalic_db_core.access_policy import (
    AccessPolicy,
    MaskStyle,
    ObjectPolicy,
    ObjectRef,
    Permission,
)
from datalic_db_core.access_policy_port import AccessDenied
from datalic_db_core.text_search import (
    RANKED_BY_MEANING,
    SEARCH_FALLBACK,
    SEARCH_HYBRID_FUSED,
    SEARCH_HYBRID_NATIVE,
    SEARCH_MODES,
    SEARCH_NATIVE,
    SEARCH_NONE,
    SEARCH_VECTOR,
    check_search_mode,
    search_metadata,
)
from datalic_db_core.vector_search import (
    HYBRID_FUSED,
    HYBRID_MODES,
    HYBRID_NATIVE,
    HYBRID_NONE,
    MAX_VECTOR_DIMENSIONS,
    VECTOR_MODES,
    VECTOR_NATIVE,
    VECTOR_NONE,
    check_hybrid_mode,
    check_query_vector,
    check_vector_mode,
    hybrid_search_mode,
    resolve_vector_scope,
    search_vector_unsupported,
    vector_search_mode,
)


ORDERS = ObjectRef(database="shop", schema="public", name="reviews")
COLUMNS = ["id", "body", "embedding", "email"]


def _policy(*, deny_embedding: bool = False, mask: MaskStyle | None = None):
    """A policy granting the object, with the embedding column tuned per test."""
    return AccessPolicy(
        objects={
            ORDERS: ObjectPolicy(
                permission=Permission.READ,
                deny_columns=frozenset({"embedding"}) if deny_embedding else frozenset(),
                mask_columns={"embedding": mask} if mask else {},
            )
        }
    )


# --- the vocabulary --------------------------------------------------------------------


def test_the_vector_modes_are_a_closed_set():
    assert VECTOR_MODES == ("native", "none")
    for mode in VECTOR_MODES:
        assert check_vector_mode(mode) == mode


def test_an_unknown_vector_mode_raises():
    """A planner that cannot tell "this engine searches by meaning" from "this
    engine does not" will plan one and get the other."""
    with pytest.raises(ValueError, match="unknown vector-search mode"):
        check_vector_mode("sort-of")


def test_the_hybrid_modes_are_a_closed_set():
    assert HYBRID_MODES == ("native", "fused", "none")
    for mode in HYBRID_MODES:
        assert check_hybrid_mode(mode) == mode


def test_an_unknown_hybrid_mode_raises():
    with pytest.raises(ValueError, match="unknown hybrid-search mode"):
        check_hybrid_mode("blended")


def test_the_result_modes_extend_the_existing_vocabulary():
    """The S2 envelope's `mode` field, extended rather than duplicated — one
    vocabulary for every surface above."""
    assert SEARCH_VECTOR == "vector"
    assert SEARCH_HYBRID_FUSED == "hybrid_fused"
    assert SEARCH_HYBRID_NATIVE == "hybrid_native"
    for mode in SEARCH_MODES:
        assert check_search_mode(mode) == mode
    assert set(RANKED_BY_MEANING) <= set(SEARCH_MODES)


# --- what an engine can do -----------------------------------------------------------------


def test_a_vector_store_is_declared_native():
    assert vector_search_mode("qdrant") == VECTOR_NATIVE
    assert vector_search_mode("elasticsearch") == VECTOR_NATIVE


def test_an_engine_whose_capability_depends_on_an_extension_is_declared_none():
    """Conservative on purpose: a control plane installs no driver and cannot
    see whether pgvector is present on this particular database. Declaring
    native would make it promise something the connection may not have — the
    driver, which can check, corrects it upward."""
    assert vector_search_mode("postgresql") == VECTOR_NONE
    assert vector_search_mode("mongodb") == VECTOR_NONE


def test_an_engine_nobody_declared_gets_none():
    """Promising a capability an engine may not have produces a plan it cannot
    honour; promising none costs a fallback to lexical that still answers."""
    assert vector_search_mode("some-new-engine") == VECTOR_NONE


def test_hybrid_needs_both_halves():
    """An engine can only combine what it can produce. With one half missing
    there is nothing to combine, whatever a table might claim."""
    assert (
        hybrid_search_mode("elasticsearch", lexical=SEARCH_NATIVE, vector=VECTOR_NATIVE)
        == HYBRID_NATIVE
    )
    assert (
        hybrid_search_mode("elasticsearch", lexical=SEARCH_NONE, vector=VECTOR_NATIVE)
        == HYBRID_NONE
    )
    assert (
        hybrid_search_mode("elasticsearch", lexical=SEARCH_NATIVE, vector=VECTOR_NONE)
        == HYBRID_NONE
    )


def test_an_engine_with_no_native_primitive_fuses_above_the_driver():
    assert (
        hybrid_search_mode("postgresql", lexical=SEARCH_NATIVE, vector=VECTOR_NATIVE)
        == HYBRID_FUSED
    )


# --- what a governed vector search may touch ------------------------------------------------


def test_the_ordinary_case_resolves():
    scope = resolve_vector_scope(_policy(), ORDERS, COLUMNS, "embedding")
    assert scope.vector_column == "embedding"
    assert "body" in scope.visible_columns


def test_the_embedding_column_is_matched_without_regard_to_case():
    scope = resolve_vector_scope(_policy(), ORDERS, COLUMNS, "EMBEDDING")
    assert scope.vector_column == "embedding"


def test_a_denied_embedding_column_refuses_the_search():
    """Ranking rows by their distance in a column the caller may not read still
    tells them what is in it — the ordering is the information."""
    with pytest.raises(AccessDenied, match="ordering is the information"):
        resolve_vector_scope(_policy(deny_embedding=True), ORDERS, COLUMNS, "embedding")


def test_a_masked_embedding_column_refuses_the_search():
    """Either the values are real and the mask did nothing, or they are
    transformed and the distances are noise presented as relevance."""
    with pytest.raises(AccessDenied, match="broken one"):
        resolve_vector_scope(
            _policy(mask=MaskStyle.REDACT),
            ORDERS,
            COLUMNS,
            "embedding",
            supported_masks=[MaskStyle.REDACT],
        )


def test_an_embedding_column_that_is_not_there_refuses():
    with pytest.raises(AccessDenied):
        resolve_vector_scope(_policy(), ORDERS, COLUMNS, "no_such_column")


# --- the query vector -------------------------------------------------------------------------


def test_a_query_vector_comes_back_as_plain_floats():
    assert check_query_vector([1, 2.5, -3]) == [1.0, 2.5, -3.0]


def test_an_empty_query_vector_raises():
    with pytest.raises(ValueError, match="non-empty"):
        check_query_vector([])


def test_a_vector_holding_something_that_is_not_a_number_raises():
    """What arrives here has crossed at least one process boundary. Finding out
    at the driver — inside a composed query, in whatever the dialect does with a
    bad literal — is the expensive way to find out."""
    with pytest.raises(ValueError, match="holds numbers"):
        check_query_vector([1.0, "two", 3.0])


def test_a_vector_of_booleans_raises():
    """isinstance(True, int) is True in Python, so this would otherwise sail
    straight through."""
    with pytest.raises(ValueError, match="holds numbers"):
        check_query_vector([True, False])


def test_an_absurdly_wide_vector_raises():
    with pytest.raises(ValueError, match="beyond"):
        check_query_vector([0.0] * (MAX_VECTOR_DIMENSIONS + 1))


# --- honesty about the result -------------------------------------------------------------------


def test_a_vector_result_cannot_claim_to_be_unranked():
    """A nearest-neighbour query with no ordering is not a search, it is a scan."""
    with pytest.raises(ValueError, match="ranked by construction"):
        search_metadata(mode=SEARCH_VECTOR, ranked=False, matched_columns=["body"])


def test_a_fallback_result_still_cannot_claim_to_be_ranked():
    """The rule the lexical port already held, unchanged by this card."""
    with pytest.raises(ValueError, match="cannot be ranked"):
        search_metadata(mode=SEARCH_FALLBACK, ranked=True, matched_columns=["body"])


def test_a_hybrid_result_reports_its_mode():
    meta = search_metadata(
        mode=SEARCH_HYBRID_NATIVE, ranked=True, matched_columns=["body"]
    )
    assert meta["search_mode"] == "hybrid_native"
    assert meta["search_ranked"] is True


# --- the refusal a driver inherits ------------------------------------------------------------------


def test_an_unimplemented_driver_refuses_and_names_the_fallback():
    """A caller told "this engine cannot search by meaning" runs the lexical
    search and says which one it ran. A caller handed an empty list concludes
    that nothing matched."""
    with pytest.raises(NotImplementedError) as caught:
        asyncio.run(search_vector_unsupported("sqlserver"))
    message = str(caught.value)
    assert "sqlserver" in message
    assert "lexical search instead" in message
    assert "dialect's repo" in message


# --- the sidecar mode ---------------------------------------------------------------


def test_a_sidecar_result_has_its_own_mode():
    """Its own token rather than reusing `native`, for a reason that matters at
    the moment somebody acts on a result: an index is a cache of what the source
    looked like when it was built, so these results can be LESS COMPLETE than the
    source in a way a native search never is. A surface that could not tell the
    two apart could not say so."""
    from datalic_db_core.text_search import SEARCH_SIDECAR

    assert SEARCH_SIDECAR == "sidecar"
    assert check_search_mode(SEARCH_SIDECAR) == SEARCH_SIDECAR
    assert SEARCH_SIDECAR in SEARCH_MODES


def test_a_sidecar_result_may_be_ranked_or_not():
    """An index built in a store with a real full-text index ranks; one built in
    a store without does not. Both are honest, so neither is forced here — the
    surface reports what it actually got."""
    from datalic_db_core.text_search import SEARCH_SIDECAR

    ranked = search_metadata(mode=SEARCH_SIDECAR, ranked=True, matched_columns=["body"])
    assert ranked["search_ranked"] is True
    unranked = search_metadata(
        mode=SEARCH_SIDECAR, ranked=False, matched_columns=["body"]
    )
    assert unranked["search_ranked"] is False


# --- a per-connection capability is not a class-level claim -----------------------------


def test_a_property_declaration_falls_back_to_the_table():
    """A string on the class claims something about the ENGINE. A property
    claims something about ONE CONNECTION — pgvector is installed or it is not,
    sqlite-vec loaded or it did not — and this function has no connection to
    ask.

    Falling back is the safe direction: the table under-promises, and the driver
    corrects it upward at the moment it has a real connection in hand. Reading
    the property object off the class and stringifying it produced
    "<property object at 0x...>", which failed the vocabulary check — loud, but
    for the wrong reason, and it made a driver's honesty about per-connection
    capability look like a bug in the driver.
    """
    from datalic_db_core.vector_search import _class_declaration

    class _PerConnection:
        @property
        def VECTOR_SEARCH_MODE(self):  # noqa: N802 - mirrors the driver shape
            return VECTOR_NATIVE

    declared = getattr(_PerConnection, "VECTOR_SEARCH_MODE", None)
    assert _class_declaration(declared, "postgresql", check_vector_mode) is None


def test_a_string_declaration_is_read():
    from datalic_db_core.vector_search import _class_declaration

    assert (
        _class_declaration(VECTOR_NATIVE, "qdrant", check_vector_mode)
        == VECTOR_NATIVE
    )


def test_a_declaration_that_is_neither_is_ignored_rather_than_guessed_at():
    from datalic_db_core.vector_search import _class_declaration

    assert _class_declaration(object(), "somewhere", check_vector_mode) is None
