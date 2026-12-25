"""PostgreSQL renders the aggregate-only tier as a k-anonymous relation.

No live DB: ``apply_access_policy`` is a pure SQL builder, so these tests assert
on the emitted statement. The guarantee: an object granted ``aggregate`` never
yields a raw row, and a group smaller than ``min_group_size`` never survives.
"""

import pytest

from datalic_db_core import (
    AccessDenied,
    AccessPolicy,
    MaskStyle,
    ObjectPolicy,
    ObjectRef,
    Permission,
)
from datalic_postgresql.connector import PostgreSQLConnector

PAYMENTS = ObjectRef(database="analytics", schema="public", name="payments")
COLUMNS = ["id", "customer_id", "amount"]


def _connector() -> PostgreSQLConnector:
    return PostgreSQLConnector({"schema": "public"})


def _policy(min_group_size=None, **kwargs) -> AccessPolicy:
    return AccessPolicy(
        objects={
            PAYMENTS: ObjectPolicy(
                permission=Permission.AGGREGATE,
                min_group_size=min_group_size,
                **kwargs,
            )
        }
    )


def test_the_driver_declares_it_can_render_the_tier():
    from datalic_postgresql.access_policy import _SUPPORTED_AGGREGATION

    assert Permission.AGGREGATE in _SUPPORTED_AGGREGATION


def test_an_aggregate_grant_groups_the_whole_projection():
    sql = _connector().apply_access_policy(PAYMENTS, _policy(), COLUMNS)
    assert sql == (
        'SELECT "id", "customer_id", "amount" FROM "public"."payments" '
        "GROUP BY 1, 2, 3"
    )


def test_a_threshold_suppresses_groups_below_it():
    sql = _connector().apply_access_policy(PAYMENTS, _policy(5), COLUMNS)
    assert sql.endswith("GROUP BY 1, 2, 3 HAVING COUNT(*) >= 5")


def test_the_threshold_applies_after_the_row_filters():
    """The WHERE narrows the population; the HAVING thresholds its groups."""
    sql = _connector().apply_access_policy(
        PAYMENTS, _policy(3, row_filters=("region = 'x'",)), COLUMNS
    )
    assert sql == (
        'SELECT "id", "customer_id", "amount" FROM "public"."payments" '
        "WHERE (region = 'x') GROUP BY 1, 2, 3 HAVING COUNT(*) >= 3"
    )


def test_a_masked_column_is_grouped_by_its_ordinal_not_its_alias():
    """PostgreSQL will not GROUP BY a SELECT alias, and grouping on the raw
    column would compute the threshold on a finer split than the values that
    actually leave the driver. The ordinal groups on the masked expression."""
    sql = _connector().apply_access_policy(
        PAYMENTS, _policy(2, mask_columns={"amount": MaskStyle.REDACT}), COLUMNS
    )
    assert "'***' AS \"amount\"" in sql
    assert sql.endswith("GROUP BY 1, 2, 3 HAVING COUNT(*) >= 2")


def test_a_denied_column_is_absent_from_the_group_key():
    sql = _connector().apply_access_policy(
        PAYMENTS, _policy(4, deny_columns=frozenset({"customer_id"})), COLUMNS
    )
    assert "customer_id" not in sql
    assert sql.endswith("GROUP BY 1, 2 HAVING COUNT(*) >= 4")


def test_a_plain_read_grant_emits_no_group_by():
    """Regression: the aggregate tail must not leak into an ordinary read."""
    policy = AccessPolicy(
        objects={PAYMENTS: ObjectPolicy(permission=Permission.READ)}
    )
    sql = _connector().apply_access_policy(PAYMENTS, policy, COLUMNS)
    assert "GROUP BY" not in sql
    assert "HAVING" not in sql


def test_a_denied_object_still_raises():
    policy = AccessPolicy(
        objects={PAYMENTS: ObjectPolicy(permission=Permission.NONE)}
    )
    with pytest.raises(AccessDenied):
        _connector().apply_access_policy(PAYMENTS, policy, COLUMNS)
