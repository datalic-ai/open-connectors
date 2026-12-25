"""Snowflake fuses above the driver, and says so.

These are small on purpose. There is no query to inspect, because the whole
point is that this driver composes none: Cortex Search is a service object with
its own indexed copy of the data, its own fixed column set, and its own
embedding model, so it cannot be pointed at a policy-scoped table and cannot be
handed the caller's query vector. The reasoning lives in the module docstring of
``datalic_snowflake.hybrid_search``.

What is worth pinning is that the honesty survives a refactor: that the
declaration stays ``fused``, that db-core resolves it to ``fused`` for a caller
asking what this connection can do, and that no ``search_hybrid`` grows here
without someone deleting the reasoning first.
"""

from __future__ import annotations

import pytest

from datalic_db_core import (
    HYBRID_FUSED,
    HYBRID_NATIVE,
    SEARCH_FALLBACK,
    SEARCH_NONE,
    VECTOR_NATIVE,
    VECTOR_NONE,
    hybrid_search_mode,
)
from datalic_db_core.registry import ConnectorRegistry
from datalic_db_core.vector_search import HYBRID_NONE

from datalic_snowflake import SnowflakeConnector


CONFIG = {
    "account": "a", "user": "u", "password": "p",
    "database": "shop", "schema": "public", "warehouse": "w",
}


@pytest.fixture
def registered():
    """Make the registry answer for this driver without discovery."""
    ConnectorRegistry.register("snowflake", SnowflakeConnector)
    return SnowflakeConnector(CONFIG)


def test_the_driver_declares_that_the_caller_fuses_the_two_rankings(registered):
    """Cortex Search is a service object over a query fixed at creation time,
    not a function over a table, so there is no way to compose it as a governed
    read of an arbitrary policy-scoped object. Declaring native and returning
    something else would be the one failure worse than not having the feature."""
    assert registered.HYBRID_SEARCH_MODE == HYBRID_FUSED
    assert registered.HYBRID_SEARCH_MODE != HYBRID_NATIVE


def test_db_core_resolves_this_connection_to_the_fused_mode(registered):
    """The shared table lists Snowflake optimistically because it cannot see an
    account. The driver is the authority, and here it corrects that answer
    downward — which is the only direction the design allows."""
    assert hybrid_search_mode(
        "snowflake", lexical=SEARCH_FALLBACK, vector=VECTOR_NATIVE
    ) == HYBRID_FUSED


def test_a_connection_that_cannot_search_by_meaning_has_nothing_to_fuse(registered):
    """One half missing leaves nothing to combine, whatever any declaration
    says."""
    assert hybrid_search_mode(
        "snowflake", lexical=SEARCH_FALLBACK, vector=VECTOR_NONE
    ) == HYBRID_NONE
    assert hybrid_search_mode(
        "snowflake", lexical=SEARCH_NONE, vector=VECTOR_NATIVE
    ) == HYBRID_NONE


def test_no_hybrid_search_method_is_offered(registered):
    """A method that could not honour the contract — it would ignore the
    caller's query vector, search a column set fixed by whoever created the
    service, and post-filter the top k — is worse than no method. The caller
    reads the declared mode and fuses two searches it can govern."""
    assert not hasattr(registered, "search_hybrid")


def test_the_two_halves_the_caller_fuses_are_both_still_there(registered):
    """The fused path costs two searches and still answers. It only works if
    both governed searches exist on this driver."""
    assert hasattr(registered, "search_vector")
    assert registered.VECTOR_SEARCH_MODE == VECTOR_NATIVE
