"""The query author's note for this dialect is owned here and reaches db-core.

Symptom that motivated this: db-core's authoring_guidance returned
nothing for this dialect, so the model that writes the query had no idea
of the JSON request shape ``execute()`` accepts and wrote console / shell
syntax instead.
"""

from __future__ import annotations

import json
import re

from datalic_db_core import authoring_guidance
from datalic_elasticsearch.authoring import AUTHORING_GUIDANCE
from datalic_elasticsearch.connector import ElasticsearchConnector

# Business-domain vocabulary the shared prompt must not carry (engine, not cage).
_FORBIDDEN = (
    "QoQ", "MoM", "WoW", "YoY", "EMEA", "APAC", "revenue", "customer",
    "orders", "region", "country", "product", "category", "channel",
    "segment", "mid-market", "sales",
)


def test_connector_declares_the_guidance():
    assert ElasticsearchConnector.authoring_guidance == AUTHORING_GUIDANCE


def test_db_core_returns_the_connector_note():
    assert authoring_guidance("elasticsearch", connector=ElasticsearchConnector) == AUTHORING_GUIDANCE
    # And through the registry, as the SDK resolves it.
    assert authoring_guidance("elasticsearch") == AUTHORING_GUIDANCE


def test_guidance_names_the_request_keys():
    assert '"index"' in AUTHORING_GUIDANCE
    assert '"aggs"' in AUTHORING_GUIDANCE


def test_guidance_example_is_valid_json_with_the_required_key():
    example = AUTHORING_GUIDANCE.split("Example: ", 1)[1].strip()
    parsed = json.loads(example)
    assert "index" in parsed and "aggs" in parsed


def test_guidance_is_domain_agnostic():
    lowered = AUTHORING_GUIDANCE.lower()
    for token in _FORBIDDEN:
        assert not re.search(rf"\b{re.escape(token.lower())}\b", lowered), token
