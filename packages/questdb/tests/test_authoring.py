"""The QuestDB authoring note: shape-only, and its examples pass the guard."""

from __future__ import annotations

import re

from datalic_questdb import QuestDBConnector
from datalic_questdb.authoring import AUTHORING_GUIDANCE

FORBIDDEN = ["QoQ", "MoM", "YoY", "EMEA", "APAC", "revenue", "customer", "orders", "§", "bug-"]


def test_connector_exposes_guidance():
    assert QuestDBConnector.authoring_guidance == AUTHORING_GUIDANCE


def test_guidance_mentions_extensions_and_shape():
    for token in ("SAMPLE BY", "LATEST ON", "ASOF JOIN", "SELECT", "single quotes"):
        assert token in AUTHORING_GUIDANCE


def test_guidance_is_domain_agnostic():
    for token in FORBIDDEN:
        assert token not in AUTHORING_GUIDANCE


def test_guidance_uses_placeholders():
    assert re.search(r"<table>", AUTHORING_GUIDANCE)
