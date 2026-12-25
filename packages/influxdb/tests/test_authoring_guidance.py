"""The query author's note for this dialect is owned here and reaches db-core.

The engine used to hardcode this dialect's query-format hint in its own
grounding module (a dialect fragment in a cross-dialect repo).
The text now lives in this connector and db-core hands it to the author;
the SDK ships it in the discovered profile to a host with no driver.
"""

from __future__ import annotations

import re

from datalic_db_core import authoring_guidance
from datalic_influxdb.authoring import AUTHORING_GUIDANCE
from datalic_influxdb.connector import InfluxDBConnector

# Business-domain vocabulary the shared prompt must not carry (engine, not cage).
_FORBIDDEN = (
    "QoQ", "MoM", "WoW", "YoY", "EMEA", "APAC", "revenue", "customer",
    "orders", "region", "country", "product", "category", "channel",
    "segment", "mid-market", "sales",
)


def test_connector_declares_the_guidance():
    assert InfluxDBConnector.authoring_guidance == AUTHORING_GUIDANCE


def test_db_core_returns_the_connector_note():
    assert authoring_guidance("influxdb", connector=InfluxDBConnector) == AUTHORING_GUIDANCE
    # And through the registry, as the SDK resolves it.
    assert authoring_guidance("influxdb") == AUTHORING_GUIDANCE


def test_guidance_names_the_request_shape():
    for token in ("from(bucket:", "range(start:", "Never write to()"):
        assert token in AUTHORING_GUIDANCE, token


def test_guidance_is_domain_agnostic():
    lowered = AUTHORING_GUIDANCE.lower()
    for token in _FORBIDDEN:
        assert not re.search(rf"\b{re.escape(token.lower())}\b", lowered), token
