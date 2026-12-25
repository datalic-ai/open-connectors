"""apply_access_policy on Redis — key-prefix tenancy scope composition.

Redis has no rows or columns; the policy's row filter is the canonical
``{"key_prefix_template": ["seg", ..., ":subject", ...]}`` JSON form (a
list of segments joined with ``:``), and apply_access_policy binds it into
a ``{"key_prefix": "..."}`` scope descriptor. Everything non-conforming or
unbindable is refused with AccessDenied — fail closed.
"""
from __future__ import annotations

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
from datalic_redis import RedisConnector

ORDERS = ObjectRef(database="db0", name="orders")
COLUMNS = ["key", "value"]

TEMPLATE = json.dumps({"key_prefix_template": ["tenant", ":subject", "orders"]})
STATIC_TEMPLATE = json.dumps({"key_prefix_template": ["tenant", "acme", "orders"]})


def _conn() -> RedisConnector:
    return RedisConnector({"host": "localhost"})


def _policy(
    row_filters: tuple[str, ...] = (),
    permission: Permission = Permission.READ,
    allow_columns: frozenset[str] | None = None,
    deny_columns: frozenset[str] = frozenset(),
) -> AccessPolicy:
    return AccessPolicy(
        objects={
            ORDERS: ObjectPolicy(
                permission=permission,
                allow_columns=allow_columns,
                deny_columns=deny_columns,
                row_filters=row_filters,
            )
        }
    )


def test_connector_supports_access_policy_port():
    assert isinstance(_conn(), SupportsAccessPolicy)


def test_binds_subject_into_prefix():
    """The ':subject' segment becomes the validated subject; the prefix
    keeps the trailing ':' so sibling keys cannot prefix-match."""
    scope = _conn().apply_access_policy(
        ORDERS, _policy((TEMPLATE,)), COLUMNS, subject="42"
    )
    assert scope == {"key_prefix": "tenant:42:orders:"}


def test_static_template_needs_no_subject():
    scope = _conn().apply_access_policy(ORDERS, _policy((STATIC_TEMPLATE,)), COLUMNS)
    assert scope == {"key_prefix": "tenant:acme:orders:"}


def test_denied_object_refuses():
    with pytest.raises(AccessDenied):
        _conn().apply_access_policy(
            ORDERS, _policy((TEMPLATE,), permission=Permission.NONE),
            COLUMNS, subject="42",
        )


def test_unlisted_object_refuses():
    """Deny-by-default: an object the policy never names is refused."""
    other = ObjectRef(database="db0", name="sessions")
    with pytest.raises(AccessDenied):
        _conn().apply_access_policy(
            other, _policy((TEMPLATE,)), COLUMNS, subject="42"
        )


def test_template_without_subject_refuses():
    """A subject-templated filter with no subject must never run unbound."""
    with pytest.raises(AccessDenied):
        _conn().apply_access_policy(ORDERS, _policy((TEMPLATE,)), COLUMNS)


def test_unsafe_subject_refuses():
    with pytest.raises(AccessDenied):
        _conn().apply_access_policy(
            ORDERS, _policy((TEMPLATE,)), COLUMNS, subject="42 OR *"
        )


def test_subject_with_colon_refuses():
    """A ':' inside the subject would splice extra key segments into the
    prefix (tenant:42:admin:orders:) — stricter than the shared gate."""
    with pytest.raises(AccessDenied, match="':'"):
        _conn().apply_access_policy(
            ORDERS, _policy((TEMPLATE,)), COLUMNS, subject="42:admin"
        )


@pytest.mark.parametrize(
    "raw",
    [
        "tenant:42:orders:",  # not JSON
        json.dumps({"prefix": ["tenant"]}),  # wrong key
        json.dumps({"key_prefix_template": "tenant:42"}),  # string, not list
        json.dumps({"key_prefix_template": []}),  # empty list
        json.dumps({"key_prefix_template": ["tenant", ":subject"], "x": 1}),  # extra key
        json.dumps({"key_prefix_template": ["ten:ant", "orders"]}),  # ':' in segment
        json.dumps({"key_prefix_template": ["tenant", "*"]}),  # glob in segment
        json.dumps({"key_prefix_template": ["tenant", 42]}),  # non-string segment
        json.dumps({"key_prefix_template": ["tenant", ""]}),  # empty segment
        json.dumps({"key_prefix_template": ["tenant", ":subject_kind"]}),  # near-placeholder
    ],
)
def test_malformed_filter_refuses(raw):
    """Every non-canonical filter form is refused, never loosely read."""
    with pytest.raises(AccessDenied):
        _conn().apply_access_policy(ORDERS, _policy((raw,)), COLUMNS, subject="42")


def test_deny_columns_refuses():
    """Column masks don't map to a key-value store — refuse loudly rather
    than silently ignoring what the mask meant to hide."""
    with pytest.raises(AccessDenied, match="column masking does not apply"):
        _conn().apply_access_policy(
            ORDERS,
            _policy((TEMPLATE,), deny_columns=frozenset({"value"})),
            COLUMNS, subject="42",
        )


def test_allow_columns_refuses():
    with pytest.raises(AccessDenied, match="column masking does not apply"):
        _conn().apply_access_policy(
            ORDERS,
            _policy((TEMPLATE,), allow_columns=frozenset({"key"})),
            COLUMNS, subject="42",
        )


def test_no_row_filter_refuses():
    """A Redis scope without a key prefix has nothing to enforce."""
    with pytest.raises(AccessDenied, match="key_prefix_template"):
        _conn().apply_access_policy(ORDERS, _policy(()), COLUMNS)


def test_nested_filters_compose_to_longest_prefix():
    """AND-ed prefix filters resolve to the longest when it extends the
    others (scope can only narrow)."""
    broad = json.dumps({"key_prefix_template": ["tenant", ":subject"]})
    scope = _conn().apply_access_policy(
        ORDERS, _policy((broad, TEMPLATE)), COLUMNS, subject="42"
    )
    assert scope == {"key_prefix": "tenant:42:orders:"}


def test_conflicting_filters_refuse():
    """Two prefixes neither of which extends the other can never both hold
    — refuse loudly instead of silently matching nothing."""
    other = json.dumps({"key_prefix_template": ["tenant", ":subject", "invoices"]})
    with pytest.raises(AccessDenied):
        _conn().apply_access_policy(
            ORDERS, _policy((TEMPLATE, other)), COLUMNS, subject="42"
        )
