"""The query author's note for this dialect is owned here and reaches db-core.

The engine used to hardcode this dialect's query-format hint in its own
grounding module (a dialect fragment in a cross-dialect repo).
The text now lives in this connector and db-core hands it to the author;
the SDK ships it in the discovered profile to a host with no driver.
"""

from __future__ import annotations

import re

from datalic_db_core import authoring_guidance
from datalic_dynamodb.authoring import AUTHORING_GUIDANCE
from datalic_dynamodb.connector import DynamoDBConnector

# Business-domain vocabulary the shared prompt must not carry (engine, not cage).
_FORBIDDEN = (
    "QoQ", "MoM", "WoW", "YoY", "EMEA", "APAC", "revenue", "customer",
    "orders", "region", "country", "product", "category", "channel",
    "segment", "mid-market", "sales",
)


def test_connector_declares_the_guidance():
    assert DynamoDBConnector.authoring_guidance == AUTHORING_GUIDANCE


def test_db_core_returns_the_connector_note():
    assert authoring_guidance("dynamodb", connector=DynamoDBConnector) == AUTHORING_GUIDANCE
    # And through the registry, as the SDK resolves it.
    assert authoring_guidance("dynamodb") == AUTHORING_GUIDANCE


def test_guidance_names_the_request_shape():
    for token in ("PartiQL SELECT", "secondary index"):
        assert token in AUTHORING_GUIDANCE, token


def test_guidance_is_domain_agnostic():
    lowered = AUTHORING_GUIDANCE.lower()
    for token in _FORBIDDEN:
        assert not re.search(rf"\b{re.escape(token.lower())}\b", lowered), token


def test_the_connector_says_its_queries_cannot_aggregate():
    """Symptom: "orders per status" on DynamoDB came back as 100 raw items marked
    Verified — PartiQL cannot group or count, and nothing told the engine so."""
    from datalic_db_core import query_aggregates

    assert DynamoDBConnector.query_aggregates is False
    assert query_aggregates("dynamodb", connector=DynamoDBConnector) is False
    assert query_aggregates("dynamodb") is False
    assert "GROUP BY" in AUTHORING_GUIDANCE
