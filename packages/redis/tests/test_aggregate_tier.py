"""Redis declares no aggregate-tier support, so it refuses an aggregate grant.

Redis composes a key-prefix scope rather than a query, so it never calls
`resolve_read_scope` — where every other driver's aggregate-tier gate lives.
The refusal therefore has to be its own, and it has to name the store.
"""

import pytest

from datalic_db_core import (
    AccessDenied,
    AccessPolicy,
    ObjectPolicy,
    ObjectRef,
    Permission,
)
from datalic_redis.connector import RedisConnector

ORDERS = ObjectRef(database="", schema=None, name="orders")


def _connector() -> RedisConnector:
    return RedisConnector({"host": "localhost"})


def test_the_driver_declares_no_aggregation_support():
    from datalic_redis.access_policy import _SUPPORTED_AGGREGATION

    assert _SUPPORTED_AGGREGATION == frozenset()


def test_an_aggregate_grant_is_refused_and_the_message_names_redis():
    policy = AccessPolicy(
        objects={ORDERS: ObjectPolicy(permission=Permission.AGGREGATE)}
    )
    with pytest.raises(AccessDenied) as e:
        _connector().apply_access_policy(ORDERS, policy, [])
    message = str(e.value)
    assert "Redis" in message
    assert "aggregate" in message
    assert "fail closed" in message


def test_a_read_grant_with_a_prefix_filter_still_composes_a_scope():
    """Regression: the refusal must not touch an ordinary governed read."""
    policy = AccessPolicy(
        objects={
            ORDERS: ObjectPolicy(
                permission=Permission.READ,
                row_filters=('{"key_prefix_template": ["tenant", "42", "orders"]}',),
            )
        }
    )
    scope = _connector().apply_access_policy(ORDERS, policy, [])
    assert scope == {"key_prefix": "tenant:42:orders:"}
