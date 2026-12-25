"""The aggregate-only permission tier and its k-anonymity threshold.

`Permission.AGGREGATE` means "readable, but only through an aggregating
projection the driver composes". A driver earns the tier by declaring
`supported_aggregation`; one that declares nothing refuses the grant rather
than serving the raw rows the grant exists to withhold. `min_group_size` is
the threshold that projection must apply.
"""

from __future__ import annotations

import pathlib

import pytest

from datalic_db_core.access_policy import (
    AccessPolicy,
    Action,
    MaskStyle,
    ObjectPolicy,
    ObjectRef,
    Permission,
    evaluate,
)
from datalic_db_core.access_policy_port import AccessDenied, resolve_read_scope

ORDERS = ObjectRef(database="shop", schema="public", name="orders")
COLUMNS = ["id", "customer_id", "total"]

# A driver that declares it composes an aggregating projection.
AGGREGATING = frozenset({Permission.AGGREGATE})


def aggregate_policy(min_group_size: int | None = None) -> AccessPolicy:
    return AccessPolicy(
        objects={
            ORDERS: ObjectPolicy(
                permission=Permission.AGGREGATE, min_group_size=min_group_size
            )
        }
    )


class TestPermissionOrdering:
    def test_aggregate_ranks_below_read(self):
        """AGGREGATE cannot answer a raw-row read: it is strictly weaker."""
        decision = evaluate(aggregate_policy(), ORDERS, Action.READ)
        assert decision.allowed is False
        assert "aggregate-only" in decision.reason

    def test_aggregate_satisfies_an_aggregate_action(self):
        assert evaluate(aggregate_policy(), ORDERS, Action.AGGREGATE).allowed is True

    def test_read_grant_satisfies_an_aggregate_action(self):
        """A plain READ is stronger than AGGREGATE, so it covers it."""
        policy = AccessPolicy(objects={ORDERS: ObjectPolicy(permission=Permission.READ)})
        assert evaluate(policy, ORDERS, Action.AGGREGATE).allowed is True

    def test_aggregate_never_satisfies_a_write(self):
        assert evaluate(aggregate_policy(), ORDERS, Action.WRITE).allowed is False

    def test_a_denied_object_stays_denied_for_an_aggregate_action(self):
        policy = AccessPolicy(objects={ORDERS: ObjectPolicy(permission=Permission.NONE)})
        assert evaluate(policy, ORDERS, Action.AGGREGATE).allowed is False


class TestThresholdInvariant:
    def test_a_threshold_on_a_read_grant_raises(self):
        """A raw-row read has no groups, so the threshold could never apply.

        Silently ignoring it would make min_group_size an inert field that
        nothing enforced.
        """
        with pytest.raises(ValueError, match="min_group_size"):
            ObjectPolicy(permission=Permission.READ, min_group_size=5)

    def test_a_threshold_on_a_denied_grant_raises(self):
        with pytest.raises(ValueError, match="min_group_size"):
            ObjectPolicy(permission=Permission.NONE, min_group_size=5)

    def test_a_zero_threshold_raises(self):
        with pytest.raises(ValueError, match=">= 1"):
            ObjectPolicy(permission=Permission.AGGREGATE, min_group_size=0)

    def test_a_boolean_threshold_raises(self):
        """isinstance(True, int) is True — a bool must not pass as a count."""
        with pytest.raises(ValueError, match="must be an int"):
            ObjectPolicy(permission=Permission.AGGREGATE, min_group_size=True)

    def test_an_aggregate_grant_without_a_threshold_is_valid(self):
        assert ObjectPolicy(permission=Permission.AGGREGATE).min_group_size is None


class TestNarrowing:
    def test_a_scope_raises_the_threshold_never_lowers_it(self):
        base = aggregate_policy(5)
        scope = aggregate_policy(20)
        assert base.narrow(scope).policy_for(ORDERS).min_group_size == 20
        # Symmetric: the stricter side wins whichever way round it is applied.
        assert scope.narrow(base).policy_for(ORDERS).min_group_size == 20

    def test_a_scope_can_impose_a_threshold_on_a_read_base(self):
        base = AccessPolicy(objects={ORDERS: ObjectPolicy(permission=Permission.READ)})
        narrowed = base.narrow(aggregate_policy(10))
        grant = narrowed.policy_for(ORDERS)
        assert grant.permission is Permission.AGGREGATE
        assert grant.min_group_size == 10

    def test_a_scope_cannot_widen_an_aggregate_base_to_read(self):
        base = aggregate_policy(10)
        scope = AccessPolicy(objects={ORDERS: ObjectPolicy(permission=Permission.READ)})
        grant = base.narrow(scope).policy_for(ORDERS)
        assert grant.permission is Permission.AGGREGATE
        assert grant.min_group_size == 10

    def test_narrowing_to_none_drops_the_threshold(self):
        """A denied object has no threshold — keeping one breaks the invariant."""
        base = aggregate_policy(10)
        scope = AccessPolicy(objects={ORDERS: ObjectPolicy(permission=Permission.NONE)})
        grant = base.narrow(scope).policy_for(ORDERS)
        assert grant.permission is Permission.NONE
        assert grant.min_group_size is None


class TestDriverCapabilityGate:
    def test_a_driver_declaring_nothing_refuses_an_aggregate_grant(self):
        with pytest.raises(AccessDenied) as e:
            resolve_read_scope(aggregate_policy(5), ORDERS, COLUMNS)
        assert "aggregate" in str(e.value)
        assert "fail closed" in str(e.value)

    def test_a_declaring_driver_receives_the_threshold_on_the_decision(self):
        decision, visible = resolve_read_scope(
            aggregate_policy(25), ORDERS, COLUMNS, supported_aggregation=AGGREGATING
        )
        assert decision.permission is Permission.AGGREGATE
        assert decision.min_group_size == 25
        assert visible == COLUMNS

    def test_a_read_request_is_promoted_to_an_aggregate_action(self):
        """The driver asked to READ; it may only have the aggregating form."""
        decision, _ = resolve_read_scope(
            aggregate_policy(), ORDERS, COLUMNS, supported_aggregation=AGGREGATING
        )
        assert decision.action is Action.AGGREGATE
        assert decision.allowed is True

    def test_a_plain_read_grant_carries_no_threshold(self):
        policy = AccessPolicy(objects={ORDERS: ObjectPolicy(permission=Permission.READ)})
        decision, _ = resolve_read_scope(
            policy, ORDERS, COLUMNS, supported_aggregation=AGGREGATING
        )
        assert decision.permission is Permission.READ
        assert decision.min_group_size is None
        assert decision.action is Action.READ

    def test_the_capability_gate_fires_before_the_column_mask_gate(self):
        """An aggregate grant is refused for the tier, not for the mask style.

        Both refusals are AccessDenied; the message must name the one the
        author has to fix, and the tier is the outer problem.
        """
        policy = AccessPolicy(
            objects={
                ORDERS: ObjectPolicy(
                    permission=Permission.AGGREGATE,
                    mask_columns={"total": MaskStyle.HASH},
                )
            }
        )
        with pytest.raises(AccessDenied) as e:
            resolve_read_scope(policy, ORDERS, COLUMNS)
        assert "aggregate" in str(e.value)

    def test_a_denied_object_is_refused_whatever_the_driver_declares(self):
        policy = AccessPolicy(objects={ORDERS: ObjectPolicy(permission=Permission.NONE)})
        with pytest.raises(AccessDenied):
            resolve_read_scope(
                policy, ORDERS, COLUMNS, supported_aggregation=AGGREGATING
            )

    def test_an_aggregate_schema_grant_is_gated_the_same_way(self):
        """The tier resolves through a whole-schema grant too, not just objects."""
        from datalic_db_core.access_policy import SchemaRef

        policy = AccessPolicy(
            schemas={
                SchemaRef(database="shop", schema="public"): ObjectPolicy(
                    permission=Permission.AGGREGATE, min_group_size=3
                )
            }
        )
        with pytest.raises(AccessDenied, match="aggregate"):
            resolve_read_scope(policy, ORDERS, COLUMNS)
        decision, _ = resolve_read_scope(
            policy, ORDERS, COLUMNS, supported_aggregation=AGGREGATING
        )
        assert decision.min_group_size == 3


# The monorepo root, when db-core is checked out beside its sibling drivers.
_MONOREPO = pathlib.Path(__file__).resolve().parents[2]


def _driver_access_policy_sources() -> list[pathlib.Path]:
    """Every driver's access_policy.py, read from SOURCE, not by importing.

    No virtualenv installs all two dozen driver packages, so the declaration is
    checked the way `_DECLARED_OBJECT_REF_LEVELS` is: against the text each
    driver ships.
    """
    return sorted(
        path
        for path in _MONOREPO.glob("*/datalic_*/access_policy.py")
        if path.parts[-3] != "db-core"
    )


def test_the_source_walk_is_not_vacuous():
    """A gate over an empty set proves nothing."""
    assert len(_driver_access_policy_sources()) > 10


@pytest.mark.parametrize(
    "source", _driver_access_policy_sources(), ids=lambda p: p.parts[-3]
)
def test_every_driver_declares_its_aggregation_support(source: pathlib.Path):
    """A driver answers the aggregate-tier question explicitly, or fails here.

    Defaulting to the empty set already refuses the grant, so silence is safe —
    but silence is also how `min_group_size` shipped as a field that was offered
    and no dialect enforced. The declaration forces an answer.
    """
    assert "_SUPPORTED_AGGREGATION" in source.read_text(), (
        f"{source.parts[-3]} does not declare _SUPPORTED_AGGREGATION. Declare "
        f"frozenset({{Permission.AGGREGATE}}) if the dialect can compose an "
        f"aggregating projection, or frozenset() with a comment saying why it "
        f"cannot."
    )
