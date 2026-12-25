"""The Firestore authoring note describes the JSON shape execute() accepts."""

from __future__ import annotations

import json
import re

from datalic_db_core import authoring_guidance

from datalic_firestore import FirestoreConnector
from datalic_firestore.authoring import AUTHORING_GUIDANCE
from datalic_firestore.read_guard import is_read_only_firestore


def test_connector_exposes_the_note():
    assert FirestoreConnector.authoring_guidance == AUTHORING_GUIDANCE
    assert authoring_guidance("firestore", FirestoreConnector) == AUTHORING_GUIDANCE


def test_note_rejects_sdk_chains_and_sql():
    assert "not SDK code" in AUTHORING_GUIDANCE
    assert "never SQL" in AUTHORING_GUIDANCE


def test_example_in_note_passes_the_guard():
    example = AUTHORING_GUIDANCE.split("Example: ", 1)[1]
    assert is_read_only_firestore(json.loads(example))


def test_note_is_brain_not_cage():
    forbidden = ["QoQ", "MoM", "YoY", "EMEA", "APAC", "revenue", "customers", "orders"]
    for token in forbidden:
        assert token.lower() not in AUTHORING_GUIDANCE.lower(), token
    assert not re.search(r"\bbug-|#\d+|§", AUTHORING_GUIDANCE)
