"""MongoDB renders the aggregate-only tier as ``$group`` → ``$match`` → ``$project``.

No live DB: ``apply_access_policy`` is a pure pipeline builder, so these tests
assert on the emitted stages. The guarantee: an object granted ``aggregate``
never yields a raw document, and a group smaller than ``min_group_size`` never
survives.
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
from datalic_mongodb.connector import MongoDBConnector

PAYMENTS = ObjectRef(database="shop", schema=None, name="payments")
FIELDS = ["customer_id", "amount"]


def _connector() -> MongoDBConnector:
    return MongoDBConnector({"database": "shop"})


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
    from datalic_mongodb.access_policy import _SUPPORTED_AGGREGATION

    assert Permission.AGGREGATE in _SUPPORTED_AGGREGATION


def test_an_aggregate_grant_groups_the_whole_projection():
    pipeline = _connector().apply_access_policy(PAYMENTS, _policy(), FIELDS)
    assert pipeline == [
        {
            "$group": {
                "_id": {"customer_id": "$customer_id", "amount": "$amount"},
                "__datalic_group_size": {"$sum": 1},
            }
        },
        {"$project": {"_id": 0, "customer_id": "$_id.customer_id", "amount": "$_id.amount"}},
    ]


def test_a_threshold_suppresses_groups_below_it():
    pipeline = _connector().apply_access_policy(PAYMENTS, _policy(5), FIELDS)
    assert pipeline[1] == {"$match": {"__datalic_group_size": {"$gte": 5}}}


def test_the_group_size_field_never_reaches_the_caller():
    """It exists only between the $group and the final $project."""
    pipeline = _connector().apply_access_policy(PAYMENTS, _policy(5), FIELDS)
    assert "__datalic_group_size" not in pipeline[-1]["$project"]


def test_the_row_filter_narrows_before_the_group():
    pipeline = _connector().apply_access_policy(
        PAYMENTS, _policy(2, row_filters=('{"region": "x"}',)), FIELDS
    )
    assert pipeline[0] == {"$match": {"region": "x"}}
    assert "$group" in pipeline[1]


def test_a_masked_field_is_grouped_on_its_masked_value():
    """Grouping on the raw value would threshold a finer split than the values
    that actually leave the driver, weakening the guarantee."""
    pipeline = _connector().apply_access_policy(
        PAYMENTS, _policy(2, mask_columns={"amount": MaskStyle.REDACT}), FIELDS
    )
    assert pipeline[0]["$group"]["_id"]["amount"] == {"$literal": "***"}


def test_a_denied_field_is_absent_from_the_group_key():
    pipeline = _connector().apply_access_policy(
        PAYMENTS, _policy(3, deny_columns=frozenset({"customer_id"})), FIELDS
    )
    assert "customer_id" not in pipeline[0]["$group"]["_id"]


def test_a_field_name_that_cannot_be_a_group_key_is_refused():
    """A dot reads as a path and a leading $ as an operator: dropping the field
    from the key would widen the group and weaken the threshold."""
    obj = ObjectRef(database="shop", schema=None, name="events")
    policy = AccessPolicy(
        objects={obj: ObjectPolicy(permission=Permission.AGGREGATE, min_group_size=2)}
    )
    with pytest.raises(AccessDenied, match="group key"):
        _connector().apply_access_policy(obj, policy, ["meta.host"])


def test_a_plain_read_grant_emits_the_ordinary_project_pipeline():
    """Regression: the aggregate stages must not leak into an ordinary read."""
    policy = AccessPolicy(objects={PAYMENTS: ObjectPolicy(permission=Permission.READ)})
    pipeline = _connector().apply_access_policy(PAYMENTS, policy, FIELDS)
    assert pipeline == [{"$project": {"customer_id": 1, "amount": 1, "_id": 0}}]


def test_a_denied_object_still_raises():
    policy = AccessPolicy(objects={PAYMENTS: ObjectPolicy(permission=Permission.NONE)})
    with pytest.raises(AccessDenied):
        _connector().apply_access_policy(PAYMENTS, policy, FIELDS)
