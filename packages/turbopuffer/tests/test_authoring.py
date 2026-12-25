"""The query author's note for turbopuffer is owned here and reaches db-core.

Symptom it prevents: with no note the model that writes the query does not
know the one-JSON-object request shape execute() accepts and writes REST
console syntax or SQL instead.
"""

from __future__ import annotations

import json
import re

from datalic_db_core import authoring_guidance
from datalic_db_core.enums import DatabaseType

from datalic_turbopuffer.authoring import AUTHORING_GUIDANCE
from datalic_turbopuffer.connector import TurbopufferConnector
from datalic_turbopuffer.read_guard import validate_query

_FORBIDDEN = (
    "QoQ", "MoM", "WoW", "YoY", "EMEA", "APAC", "revenue", "customer",
    "orders", "region", "country", "product", "category", "channel",
    "segment", "mid-market", "sales",
)


def test_connector_declares_the_guidance():
    assert TurbopufferConnector.authoring_guidance == AUTHORING_GUIDANCE


def test_db_core_returns_the_connector_note_when_the_dialect_is_known():
    if "turbopuffer" not in {d.value for d in DatabaseType}:
        # db-core does not list this dialect yet (shared change pending).
        assert authoring_guidance("turbopuffer", connector=TurbopufferConnector) is None
        return
    assert authoring_guidance("turbopuffer", connector=TurbopufferConnector) == AUTHORING_GUIDANCE


def test_guidance_example_passes_the_guard():
    example = AUTHORING_GUIDANCE.split("Example: ", 1)[1].strip()
    parsed = json.loads(example.replace('"<namespace>"', '"idx"'))
    assert validate_query(parsed).namespace == "idx"
    assert "aggregate_by" in parsed


def test_guidance_is_domain_agnostic():
    lowered = AUTHORING_GUIDANCE.lower()
    for token in _FORBIDDEN:
        assert not re.search(rf"\b{re.escape(token.lower())}\b", lowered), token
