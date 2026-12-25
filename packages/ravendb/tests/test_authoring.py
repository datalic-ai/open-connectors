"""The query-writing note the model sees for RavenDB."""

from __future__ import annotations

import pytest
from datalic_db_core import DatabaseType, authoring_guidance

from datalic_ravendb import RavenDBConnector
from datalic_ravendb.authoring import AUTHORING_GUIDANCE

# Business-domain vocabulary that must never appear in prompt text the model reads.
FORBIDDEN = ("QoQ", "MoM", "WoW", "YoY", "EMEA", "APAC", "region", "revenue", "customer",
             "orders", "mid-market", "country_code", "L1", "§", "bug-", "per doc")


def test_guidance_names_the_clause_order_and_limits():
    for token in ("from <Collection>", "group by", "order by", "select", "limit", "braces"):
        assert token in AUTHORING_GUIDANCE


def test_guidance_is_brain_not_cage():
    for token in FORBIDDEN:
        assert token not in AUTHORING_GUIDANCE, token


def test_connector_carries_the_note():
    assert RavenDBConnector.authoring_guidance == AUTHORING_GUIDANCE


def test_db_core_reads_the_note_off_the_connector():
    """db-core resolves the note only for dialects in its DatabaseType enum."""
    if "ravendb" not in {t.value for t in DatabaseType}:
        pytest.skip("db-core DatabaseType has no 'ravendb' member yet")
    assert authoring_guidance("ravendb", connector=RavenDBConnector) == AUTHORING_GUIDANCE
