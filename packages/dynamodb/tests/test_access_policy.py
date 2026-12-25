"""DynamoDB SupportsAccessPolicy — scope descriptor composed from a policy.

No live DB: ``apply_access_policy`` is a pure descriptor builder (the
partition key attribute is resolved from the described key schema later, in
``execute_scoped``). The guarantees pinned here:

- the two canonical row-filter forms translate into the equals / prefix key
  scope, with the ``:subject`` template bound to the validated per-request
  subject;
- the prefix form joins its segments with ``#`` and appends a trailing
  delimiter, so tenant ``42`` can never match ``TENANT#421#...``;
- any filter outside the canonical forms is refused, never dropped
  (fail closed);
- a templated filter with no (safe) subject is refused;
- a denied read / fully-masked object / write action raises AccessDenied;
- the column mask is only flagged when the policy actually constrains
  columns (DynamoDB's sampled schema must not be turned into a silent
  attribute drop for unconstrained reads).
"""

from __future__ import annotations

import pytest

from datalic_db_core import (
    AccessDenied,
    AccessPolicy,
    Action,
    ObjectPolicy,
    ObjectRef,
    Permission,
    SupportsAccessPolicy,
)
from datalic_dynamodb.connector import DynamoDBConnector


ORDERS = ObjectRef(database="us-east-1", name="orders")  # DynamoDB has no schema
COLUMNS = ["pk", "sk", "customer", "email", "ssn", "total"]


def _connector() -> DynamoDBConnector:
    return DynamoDBConnector({"region": "us-east-1"})


def _policy(**grant_kwargs) -> AccessPolicy:
    return AccessPolicy(
        objects={ORDERS: ObjectPolicy(permission=Permission.READ, **grant_kwargs)}
    )


def test_connector_satisfies_the_protocol():
    assert isinstance(_connector(), SupportsAccessPolicy)


# ── Canonical filter forms → key scope ─────────────────────────────────


def test_equals_form_binds_the_request_subject():
    policy = _policy(row_filters=('{"partition_key_equals": ":subject"}',))
    scope = _connector().apply_access_policy(ORDERS, policy, COLUMNS, subject="42")
    assert scope["key_scope"] == {"form": "equals", "value": "42"}
    assert scope["table"] == "orders"


def test_equals_form_accepts_a_literal_tenant_value():
    # A fixed tenant needs no subject at all.
    policy = _policy(row_filters=('{"partition_key_equals": "acme-7"}',))
    scope = _connector().apply_access_policy(ORDERS, policy, COLUMNS)
    assert scope["key_scope"] == {"form": "equals", "value": "acme-7"}


def test_prefix_form_joins_segments_and_appends_trailing_delimiter():
    # Trailing "#" so the bound prefix TENANT#42# never matches TENANT#421#.
    policy = _policy(row_filters=('{"partition_key_prefix": ["TENANT", ":subject"]}',))
    scope = _connector().apply_access_policy(ORDERS, policy, COLUMNS, subject="42")
    assert scope["key_scope"] == {"form": "prefix", "value": "TENANT#42#"}
    assert not "TENANT#421#USER#1".startswith(scope["key_scope"]["value"])


def test_no_row_filters_yields_no_key_scope():
    policy = _policy()
    scope = _connector().apply_access_policy(ORDERS, policy, COLUMNS)
    assert scope["key_scope"] is None


# ── Malformed filters are refused, never dropped ───────────────────────


@pytest.mark.parametrize(
    "raw",
    [
        "tenant_id = 42",  # SQL-style text, not JSON
        "[1, 2, 3]",  # valid JSON, not an object
        '{"tenant_id": ":subject"}',  # unknown key — Mongo-style filter
        '{"partition_key_equals": ":subject", "partition_key_prefix": ["T"]}',
        '{"partition_key_equals": 42}',  # non-string value
        '{"partition_key_equals": ""}',  # empty value
        '{"partition_key_prefix": ":subject"}',  # not a list
        '{"partition_key_prefix": []}',  # empty list
        '{"partition_key_prefix": ["TENANT", 42]}',  # non-string segment
    ],
)
def test_non_canonical_filter_is_refused_not_dropped(raw):
    policy = _policy(row_filters=(raw,))
    with pytest.raises(AccessDenied):
        _connector().apply_access_policy(ORDERS, policy, COLUMNS, subject="42")


def test_multiple_row_filters_are_refused():
    # A read pins the partition key to ONE value/prefix — two partition
    # bounds cannot be AND-ed, so the combination is refused (fail closed).
    policy = _policy(
        row_filters=(
            '{"partition_key_equals": ":subject"}',
            '{"partition_key_prefix": ["TENANT", ":subject"]}',
        )
    )
    with pytest.raises(AccessDenied):
        _connector().apply_access_policy(ORDERS, policy, COLUMNS, subject="42")


# ── Subject gate (shared resolve_subject semantics) ─────────────────────


def test_templated_filter_without_subject_is_refused():
    policy = _policy(row_filters=('{"partition_key_equals": ":subject"}',))
    with pytest.raises(AccessDenied):
        _connector().apply_access_policy(ORDERS, policy, COLUMNS)


def test_unsafe_subject_is_refused_never_escaped():
    policy = _policy(row_filters=('{"partition_key_equals": ":subject"}',))
    with pytest.raises(AccessDenied):
        _connector().apply_access_policy(
            ORDERS, policy, COLUMNS, subject='42" OR "1"="1'
        )


def test_placeholder_lookalike_segment_is_not_substituted():
    # ":subject_kind" is a different token — no subject is required and the
    # segment passes through verbatim.
    policy = _policy(row_filters=('{"partition_key_prefix": ["K", ":subject_kind"]}',))
    scope = _connector().apply_access_policy(ORDERS, policy, COLUMNS)
    assert scope["key_scope"] == {"form": "prefix", "value": "K#:subject_kind#"}


# ── Column mask ─────────────────────────────────────────────────────────


def test_denied_column_never_appears_in_visible():
    policy = _policy(deny_columns=frozenset({"ssn"}))
    scope = _connector().apply_access_policy(ORDERS, policy, COLUMNS)
    assert "ssn" not in scope["visible"]
    assert scope["mask_columns"] is True


def test_allow_list_keeps_only_allowed_columns():
    policy = _policy(allow_columns=frozenset({"pk", "total"}))
    scope = _connector().apply_access_policy(ORDERS, policy, COLUMNS)
    assert scope["visible"] == ["pk", "total"]
    assert scope["mask_columns"] is True


def test_unconstrained_columns_do_not_force_a_mask():
    # DynamoDB's column list is sampled (sparse schema) — an unconstrained
    # read must not project, or attributes the sample missed would vanish.
    policy = _policy(row_filters=('{"partition_key_equals": "t1"}',))
    scope = _connector().apply_access_policy(ORDERS, policy, COLUMNS)
    assert scope["mask_columns"] is False
    assert scope["visible"] == COLUMNS


# ── Fail-closed policy gates (shared resolve_read_scope semantics) ─────


def test_denied_read_raises():
    with pytest.raises(AccessDenied):
        _connector().apply_access_policy(ORDERS, AccessPolicy(), COLUMNS)


def test_fully_masked_object_raises():
    policy = _policy(allow_columns=frozenset())
    with pytest.raises(AccessDenied):
        _connector().apply_access_policy(ORDERS, policy, COLUMNS)


def test_write_action_denied_when_only_read_granted():
    policy = _policy()
    with pytest.raises(AccessDenied):
        _connector().apply_access_policy(ORDERS, policy, COLUMNS, Action.WRITE)
