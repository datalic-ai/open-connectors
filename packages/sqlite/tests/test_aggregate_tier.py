"""SQLite declares no aggregate-tier support, so it refuses an aggregate grant.

The empty declaration is the fail-closed answer: rather than serving the raw
rows an ``aggregate`` grant exists to withhold, the driver refuses the read and
says which grant caused it.
"""

import pytest

from datalic_db_core import (
    AccessDenied,
    AccessPolicy,
    ObjectPolicy,
    ObjectRef,
    Permission,
)
from datalic_sqlite.connector import SQLiteConnector

PAYMENTS = ObjectRef(database="main", schema=None, name="payments")
COLUMNS = ["id", "customer_id", "amount"]


def _connector() -> SQLiteConnector:
    return SQLiteConnector({"database": ":memory:"})


def test_the_driver_declares_no_aggregation_support():
    """Explicit, not silent. Silence is what made min_group_size inert."""
    from datalic_sqlite.access_policy import _SUPPORTED_AGGREGATION

    assert _SUPPORTED_AGGREGATION == frozenset()


def test_an_aggregate_grant_is_refused_and_the_message_names_the_tier():
    policy = AccessPolicy(
        objects={PAYMENTS: ObjectPolicy(permission=Permission.AGGREGATE)}
    )
    with pytest.raises(AccessDenied) as e:
        _connector().apply_access_policy(PAYMENTS, policy, COLUMNS)
    assert "aggregate" in str(e.value)
    assert "fail closed" in str(e.value)


def test_a_thresholded_aggregate_grant_is_refused_too():
    policy = AccessPolicy(
        objects={
            PAYMENTS: ObjectPolicy(permission=Permission.AGGREGATE, min_group_size=5)
        }
    )
    with pytest.raises(AccessDenied, match="aggregate"):
        _connector().apply_access_policy(PAYMENTS, policy, COLUMNS)


def test_a_plain_read_grant_is_unaffected():
    """Regression: the refusal must not touch an ordinary read."""
    policy = AccessPolicy(objects={PAYMENTS: ObjectPolicy(permission=Permission.READ)})
    sql = _connector().apply_access_policy(PAYMENTS, policy, COLUMNS)
    assert sql.startswith("SELECT")
    assert "GROUP BY" not in sql
