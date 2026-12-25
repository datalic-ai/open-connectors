"""The AQL authoring note names the accepted shapes and stays domain-neutral."""

from __future__ import annotations

import re

from datalic_arangodb.authoring import AUTHORING_GUIDANCE


def test_names_request_shape() -> None:
    for token in ("FOR", "COLLECT", "AGGREGATE", "OUTBOUND", "bindVars", "RETURN"):
        assert token in AUTHORING_GUIDANCE


def test_states_read_only_refusals() -> None:
    for token in ("INSERT", "UPDATE", "REPLACE", "REMOVE", "UPSERT", "NS::FN"):
        assert token in AUTHORING_GUIDANCE


def test_examples_use_only_placeholders() -> None:
    """Prompt text is engine, not cage: no business vocabulary or doc references."""
    forbidden = ["QoQ", "MoM", "YoY", "EMEA", "revenue", "customer", "orders", "region",
                 "per doc", "§", "bug-"]
    for word in forbidden:
        assert word.lower() not in AUTHORING_GUIDANCE.lower(), word
    assert re.search(r"<collection>", AUTHORING_GUIDANCE)
