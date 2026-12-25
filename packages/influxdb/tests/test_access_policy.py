"""InfluxDB SupportsAccessPolicy — native Flux scope from an AccessPolicy.

No live database: ``apply_access_policy`` is a pure scope builder, so these
tests assert on the emitted scope document
(``{"measurement": ..., "filters": [...], "keep": [...]}``):

- a denied column NEVER appears in ``keep`` nor in the field gate's set —
  the two arms of the column mask stay in lockstep;
- the carrier columns (``_time`` / ``_value`` / ``_measurement``) survive an
  allow-list that does not name them, but an EXPLICIT deny drops them;
- every policy row filter must be the canonical JSON form
  ``{"tag": ..., "equals": ...}`` — free-form Flux text is refused, never
  spliced (injection surface), and the predicate is composed by the driver;
- a ":subject"-templated filter binds the per-request subject as the
  comparison value; a templated filter with no (safe) subject is refused,
  and non-templated filters compose byte-for-byte with or without a subject;
- a denied read (or a fully-masked measurement) raises AccessDenied instead
  of emitting a scope (fail closed).
"""

import json

import pytest

from datalic_db_core import (
    AccessDenied,
    AccessPolicy,
    ObjectPolicy,
    ObjectRef,
    Permission,
    SupportsAccessPolicy,
)
from datalic_influxdb import InfluxDBConnector


# The bucket plays the schema role for InfluxDB v2 (list_tables contract).
CPU = ObjectRef(database="my-org", name="cpu", schema="metrics")

# describe_table order: built-in columns first, then fields, then tags.
COLUMNS = [
    "_time", "_value", "_measurement",
    "usage_user", "usage_system", "region", "tenant_id",
]


def _connector() -> InfluxDBConnector:
    return InfluxDBConnector({"org": "my-org", "bucket": "metrics"})


def _policy(**kwargs) -> AccessPolicy:
    return AccessPolicy(
        objects={CPU: ObjectPolicy(permission=Permission.READ, **kwargs)}
    )


def test_connector_satisfies_the_protocol():
    assert isinstance(_connector(), SupportsAccessPolicy)


# --- Scope shape (composition is exact and deterministic) ---


def test_scope_shape_with_denied_field():
    scope = _connector().apply_access_policy(
        CPU, _policy(deny_columns=frozenset({"usage_system"})), COLUMNS
    )
    assert scope == {
        "measurement": "cpu",
        "filters": [
            'contains(value: r._field, set: ["_time", "_value", '
            '"_measurement", "usage_user", "region", "tenant_id"])',
        ],
        "keep": [
            "_start", "_stop", "_field",
            "_time", "_value", "_measurement",
            "usage_user", "region", "tenant_id",
        ],
    }


def test_denied_field_absent_from_keep_and_field_gate():
    scope = _connector().apply_access_policy(
        CPU, _policy(deny_columns=frozenset({"usage_system"})), COLUMNS
    )
    assert "usage_system" not in scope["keep"]
    assert "usage_system" not in scope["filters"][-1]


def test_allow_list_masks_but_keeps_carrier_columns():
    """An allow-list names fields/tags; the carriers of field data
    (_time/_value/_measurement) ride along unless explicitly denied —
    otherwise every allow-list would silently return valueless rows."""
    scope = _connector().apply_access_policy(
        CPU, _policy(allow_columns=frozenset({"usage_user", "region"})), COLUMNS
    )
    assert scope["keep"] == [
        "_start", "_stop", "_field",
        "_time", "_value", "_measurement",
        "usage_user", "region",
    ]
    assert scope["filters"] == [
        'contains(value: r._field, set: ["usage_user", "region"])',
    ]
    assert "tenant_id" not in scope["keep"]
    assert "usage_system" not in scope["keep"]


def test_explicitly_denied_carrier_is_dropped_from_keep():
    scope = _connector().apply_access_policy(
        CPU, _policy(deny_columns=frozenset({"_time"})), COLUMNS
    )
    assert "_time" not in scope["keep"]


def test_structural_columns_always_kept():
    scope = _connector().apply_access_policy(CPU, _policy(), COLUMNS)
    for column in ("_start", "_stop", "_field"):
        assert column in scope["keep"]


# --- Fail-closed refusals from the shared gate ---


def test_unlisted_measurement_is_denied():
    """Deny-by-default: an empty policy (default NONE) refuses the read."""
    with pytest.raises(AccessDenied):
        _connector().apply_access_policy(CPU, AccessPolicy(), COLUMNS)


def test_fully_masked_measurement_is_denied():
    with pytest.raises(AccessDenied):
        _connector().apply_access_policy(
            CPU, _policy(allow_columns=frozenset()), COLUMNS
        )


def test_unquotable_measurement_name_is_refused():
    evil = ObjectRef(database="my-org", name='cpu" or true', schema="metrics")
    policy = AccessPolicy(
        objects={evil: ObjectPolicy(permission=Permission.READ)}
    )
    with pytest.raises(AccessDenied, match="measurement name"):
        _connector().apply_access_policy(evil, policy, COLUMNS)


# --- Row filters (canonical form, driver-composed predicates) ---


def test_literal_row_filter_composes_the_predicate():
    scope = _connector().apply_access_policy(
        CPU,
        _policy(row_filters=('{"tag": "region", "equals": "us-east-1"}',)),
        COLUMNS,
    )
    assert scope["filters"][0] == 'r["region"] == "us-east-1"'


def test_multiple_row_filters_keep_policy_order_before_the_gate():
    scope = _connector().apply_access_policy(
        CPU,
        _policy(row_filters=(
            '{"tag": "region", "equals": "us-east-1"}',
            '{"tag": "tenant_id", "equals": "t-1"}',
        )),
        COLUMNS,
    )
    assert scope["filters"][0] == 'r["region"] == "us-east-1"'
    assert scope["filters"][1] == 'r["tenant_id"] == "t-1"'
    assert scope["filters"][2].startswith("contains(value: r._field")


def test_blank_row_filters_are_skipped():
    scope = _connector().apply_access_policy(
        CPU, _policy(row_filters=("", "   ")), COLUMNS
    )
    assert len(scope["filters"]) == 1  # only the field gate


# --- Subject binding ---


def test_subject_is_bound_into_the_templated_filter():
    scope = _connector().apply_access_policy(
        CPU,
        _policy(row_filters=('{"tag": "tenant_id", "equals": ":subject"}',)),
        COLUMNS,
        subject="tenant-42",
    )
    assert scope["filters"][0] == 'r["tenant_id"] == "tenant-42"'


def test_templated_filter_without_subject_is_refused():
    with pytest.raises(AccessDenied, match="subject"):
        _connector().apply_access_policy(
            CPU,
            _policy(row_filters=('{"tag": "tenant_id", "equals": ":subject"}',)),
            COLUMNS,
        )


def test_unsafe_subject_is_refused_never_escaped():
    with pytest.raises(AccessDenied):
        _connector().apply_access_policy(
            CPU,
            _policy(row_filters=('{"tag": "tenant_id", "equals": ":subject"}',)),
            COLUMNS,
            subject='t-1" or true',
        )


def test_non_templated_filter_is_byte_for_byte_with_or_without_subject():
    policy = _policy(row_filters=('{"tag": "region", "equals": "us-east-1"}',))
    without = _connector().apply_access_policy(CPU, policy, COLUMNS)
    with_subject = _connector().apply_access_policy(
        CPU, policy, COLUMNS, subject="tenant-42"
    )
    assert without == with_subject


def test_placeholder_lookalike_value_stays_a_literal():
    """Only the exact ':subject' token binds — ':subject_kind' is a value."""
    scope = _connector().apply_access_policy(
        CPU,
        _policy(row_filters=('{"tag": "kind", "equals": ":subject_kind"}',)),
        COLUMNS,
    )
    assert scope["filters"][0] == 'r["kind"] == ":subject_kind"'


# --- Malformed row filters: refused, never spliced or dropped ---


@pytest.mark.parametrize(
    "raw",
    [
        # Free-form Flux predicate text — the injection surface this
        # driver's canonical JSON form exists to close.
        'r.tenant_id == "t-1"',
        'r["tenant_id"] == "t-1" or true',
        # JSON, wrong shapes.
        '"just-a-string"',
        '["tenant_id", "t-1"]',
        '{"tag": "tenant_id"}',
        '{"equals": "t-1"}',
        '{"tag": "a", "equals": "b", "or": "c"}',
        '{"tag": 5, "equals": "t-1"}',
        '{"tag": "tenant_id", "equals": 5}',
        # Quotable-charset violations that could break out of the literal.
        json.dumps({"tag": 'evil"tag', "equals": "x"}),
        json.dumps({"tag": "tenant_id", "equals": 'x" or true'}),
        json.dumps({"tag": "tenant_id", "equals": "a\\b"}),
    ],
)
def test_malformed_row_filter_is_refused(raw):
    with pytest.raises(AccessDenied):
        _connector().apply_access_policy(
            CPU, _policy(row_filters=(raw,)), COLUMNS, subject="tenant-42"
        )
