"""The Couchbase authoring note: shape-only, and its examples pass the guard."""

from __future__ import annotations

import re

from datalic_couchbase import CouchbaseConnector
from datalic_couchbase.authoring import AUTHORING_GUIDANCE

FORBIDDEN = ["QoQ", "MoM", "YoY", "EMEA", "APAC", "revenue", "customer", "orders", "§", "bug-"]


def test_connector_exposes_guidance():
    assert CouchbaseConnector.authoring_guidance == AUTHORING_GUIDANCE


def test_guidance_mentions_extensions_and_shape():
    for token in ("SELECT", "META(", "IS MISSING", "UNNEST", "`<bucket>`.`<scope>`.`<collection>`"):
        assert token in AUTHORING_GUIDANCE


def test_guidance_is_domain_agnostic():
    for token in FORBIDDEN:
        assert token not in AUTHORING_GUIDANCE


def test_guidance_uses_placeholders():
    assert re.search(r"<field>", AUTHORING_GUIDANCE)


def test_example_passes_guard():
    from datalic_couchbase.read_guard import is_read_only_sqlpp

    example = AUTHORING_GUIDANCE.split("Example: ", 1)[1]
    assert is_read_only_sqlpp(example)

