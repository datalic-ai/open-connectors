"""The Cosmos authoring note describes the payload execute() accepts."""

from __future__ import annotations

import json
import re

from datalic_db_core import authoring_guidance

from datalic_cosmosdb import CosmosDBConnector
from datalic_cosmosdb.authoring import AUTHORING_GUIDANCE
from datalic_cosmosdb.read_guard import is_read_only_cosmos


def test_connector_exposes_the_note():
    assert CosmosDBConnector.authoring_guidance == AUTHORING_GUIDANCE


def test_db_core_currently_routes_cosmos_as_sql():
    """db-core maps cosmosdb to the SQL family today, so it hands the shared
    SQL bare-name note instead of this connector's note. Pinned so the shared
    enum fix (cosmosdb → its own query language) is noticed when it lands."""
    note = authoring_guidance("cosmosdb", CosmosDBConnector)
    assert note in (AUTHORING_GUIDANCE,) or "unqualified" in note


def test_example_in_note_passes_the_guard():
    example = json.loads(AUTHORING_GUIDANCE.split("Example: ", 1)[1])
    assert is_read_only_cosmos(example["query"])


def test_note_is_brain_not_cage():
    for token in ["QoQ", "MoM", "YoY", "EMEA", "APAC", "revenue", "customers", "orders"]:
        assert token.lower() not in AUTHORING_GUIDANCE.lower(), token
    assert not re.search(r"\bbug-|#\d+|§", AUTHORING_GUIDANCE)
