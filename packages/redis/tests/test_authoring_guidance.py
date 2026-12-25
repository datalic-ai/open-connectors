"""The query author's note for this dialect is owned here and reaches db-core.

The engine used to hardcode this dialect's query-format hint in its own
grounding module (a dialect fragment in a cross-dialect repo).
The text now lives in this connector and db-core hands it to the author;
the SDK ships it in the discovered profile to a host with no driver.
"""

from __future__ import annotations

import re

from datalic_db_core import authoring_guidance
from datalic_redis.authoring import AUTHORING_GUIDANCE
from datalic_redis.connector import RedisConnector

# Business-domain vocabulary the shared prompt must not carry (engine, not cage).
_FORBIDDEN = (
    "QoQ", "MoM", "WoW", "YoY", "EMEA", "APAC", "revenue", "customer",
    "orders", "region", "country", "product", "category", "channel",
    "segment", "mid-market", "sales",
)


def test_connector_declares_the_guidance():
    assert RedisConnector.authoring_guidance == AUTHORING_GUIDANCE


def test_db_core_returns_the_connector_note():
    assert authoring_guidance("redis", connector=RedisConnector) == AUTHORING_GUIDANCE
    # And through the registry, as the SDK resolves it.
    assert authoring_guidance("redis") == AUTHORING_GUIDANCE


def test_guidance_names_the_request_shape():
    for token in ("SCAN 0 MATCH", "HGETALL", "no EVAL"):
        assert token in AUTHORING_GUIDANCE, token


def test_guidance_is_domain_agnostic():
    lowered = AUTHORING_GUIDANCE.lower()
    for token in _FORBIDDEN:
        assert not re.search(rf"\b{re.escape(token.lower())}\b", lowered), token


def test_redis_family_wrappers_inherit_the_note():
    from datalic_redis.connector import (
        DragonflyConnector, KeyDBConnector, ValkeyConnector,
    )

    for cls in (ValkeyConnector, DragonflyConnector, KeyDBConnector):
        assert authoring_guidance(cls.database_type, connector=cls) == AUTHORING_GUIDANCE
