"""``where`` conditions compile into filters the real google-cloud-firestore SDK
accepts. The fake client in test_connector.py takes any operator string, so it
cannot catch a spelling the SDK refuses — these tests build the SDK's own
FieldFilter objects (no network)."""

from __future__ import annotations

from datetime import datetime, timezone

import pytest

from datalic_firestore import FirestoreConnector
from datalic_firestore.read_guard import is_read_only_firestore


@pytest.mark.parametrize("op, sdk_op, value", [
    ("array-contains", "array_contains", "featured"),
    ("array-contains-any", "array_contains_any", ["a", "b"]),
])
def test_dashed_array_operators_reach_the_sdk_in_its_spelling(op, sdk_op, value):
    """Symptom seen live against Cloud Firestore: the guard and the authoring note
    accept "array-contains", but the SDK raised "Operator string 'array-contains'
    is invalid", so every array-membership query failed."""
    assert is_read_only_firestore({"collection": "c", "where": [["tags", op, value]]})
    f = FirestoreConnector._compile_where([["tags", op, value]])
    assert f.op_string == sdk_op
    f._to_pb()  # the SDK validates the operator when building the protobuf


def test_timestamp_tag_becomes_an_aware_datetime():
    """Symptom seen live: an ISO string compared against a stored Timestamp
    matched nothing (Firestore orders values by type first), so a date-range
    filter silently returned zero rows."""
    q = {"collection": "c", "where": [["created_at", ">=", {"$timestamp": "2026-03-01T00:00:00Z"}]]}
    assert is_read_only_firestore(q)
    f = FirestoreConnector._compile_where(q["where"])
    assert f.value == datetime(2026, 3, 1, tzinfo=timezone.utc)
    f._to_pb()


def test_timestamp_tag_without_zone_is_utc_and_works_inside_in_lists():
    f = FirestoreConnector._compile_where(
        [["d", "in", [{"$timestamp": "2026-01-02"}, {"$timestamp": "2026-01-03T04:05:06+02:00"}]]],
    )
    assert f.value[0] == datetime(2026, 1, 2, tzinfo=timezone.utc)
    assert f.value[1].utcoffset().total_seconds() == 7200


def test_bad_timestamp_tag_is_refused():
    with pytest.raises(ValueError, match="ISO-8601"):
        FirestoreConnector._compile_where([["d", ">", {"$timestamp": "last tuesday"}]])
    with pytest.raises(ValueError, match="ISO-8601"):
        FirestoreConnector._compile_where([["d", ">", {"$timestamp": 5}]])


def test_plain_maps_are_left_alone():
    f = FirestoreConnector._compile_where([["m", "==", {"a": 1}]])
    assert f.value == {"a": 1} and f.op_string == "=="
