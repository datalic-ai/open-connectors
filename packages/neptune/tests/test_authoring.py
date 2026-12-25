"""The Neptune authoring note names both request shapes and stays domain-neutral."""

from __future__ import annotations

from datalic_neptune.authoring import AUTHORING_GUIDANCE


def test_names_request_shapes() -> None:
    for token in ('"language"', "opencypher", "gremlin", "MATCH", "g.V()", "project("):
        assert token in AUTHORING_GUIDANCE


def test_states_refusals() -> None:
    for token in ("CREATE", "MERGE", "DELETE", "CALL", "addV", "drop", "lambdas"):
        assert token in AUTHORING_GUIDANCE


def test_examples_use_only_placeholders() -> None:
    forbidden = ["QoQ", "YoY", "EMEA", "revenue", "customer", "orders", "region",
                 "per doc", "§", "bug-"]
    for word in forbidden:
        assert word.lower() not in AUTHORING_GUIDANCE.lower(), word
    assert "<Label>" in AUTHORING_GUIDANCE
