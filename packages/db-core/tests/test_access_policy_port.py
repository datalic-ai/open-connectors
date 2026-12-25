"""Tests for the dialect-agnostic access-policy enforcement port.

This module owns the *shared* half of "enforce an AccessPolicy inside the native
query": the column masking and fail-closed refusal that every per-DB driver
reuses. The dialect-native halves (SQL WHERE / Mongo $match) are tested in the
driver repos.

Pins:
- select_columns keeps allowed columns, in order, and drops denied ones;
- resolve_read_scope raises AccessDenied on a denied action (fail-closed);
- resolve_read_scope raises AccessDenied when the mask leaves no column;
- the port's default apply_access_policy raises NotImplementedError, pointing
  at the per-DB driver (dialect-native code never lives here).
"""

import pytest

from datalic_db_core import (
    AccessDenied,
    AccessPolicy,
    AccessPolicyPort,
    Action,
    Decision,
    ObjectPolicy,
    ObjectRef,
    Permission,
    SupportsAccessPolicy,
    evaluate,
    resolve_read_scope,
    select_columns,
)


ORDERS = ObjectRef(database="analytics", schema="public", name="orders")
COLUMNS = ["id", "customer_id", "email", "ssn", "total"]


def _decision(policy: AccessPolicy, obj: ObjectRef = ORDERS) -> Decision:
    return evaluate(policy, obj, Action.READ)


# ---------------------------------------------------------------------------
# select_columns — the pure per-column verdict
# ---------------------------------------------------------------------------

class TestSelectColumns:
    def test_all_columns_when_no_mask(self):
        policy = AccessPolicy(objects={ORDERS: ObjectPolicy(permission=Permission.READ)})
        assert select_columns(_decision(policy), COLUMNS) == COLUMNS

    def test_deny_list_removes_column(self):
        policy = AccessPolicy(
            objects={
                ORDERS: ObjectPolicy(
                    permission=Permission.READ, deny_columns=frozenset({"ssn"})
                )
            }
        )
        surviving = select_columns(_decision(policy), COLUMNS)
        assert "ssn" not in surviving
        assert surviving == ["id", "customer_id", "email", "total"]

    def test_allow_list_is_the_only_visible_set(self):
        policy = AccessPolicy(
            objects={
                ORDERS: ObjectPolicy(
                    permission=Permission.READ,
                    allow_columns=frozenset({"id", "total"}),
                )
            }
        )
        # Order follows available_columns, not the allow-list's set order.
        assert select_columns(_decision(policy), COLUMNS) == ["id", "total"]

    def test_order_is_preserved(self):
        policy = AccessPolicy(objects={ORDERS: ObjectPolicy(permission=Permission.READ)})
        shuffled = ["total", "id", "email", "customer_id", "ssn"]
        assert select_columns(_decision(policy), shuffled) == shuffled

    def test_denied_decision_yields_no_columns(self):
        # Fail-closed: a denied decision never leaks columns.
        policy = AccessPolicy()  # deny by default
        assert select_columns(_decision(policy), COLUMNS) == []


# ---------------------------------------------------------------------------
# resolve_read_scope — evaluate + materialize + fail closed
# ---------------------------------------------------------------------------

class TestResolveReadScope:
    def test_returns_decision_and_visible_columns(self):
        policy = AccessPolicy(
            objects={
                ORDERS: ObjectPolicy(
                    permission=Permission.READ,
                    deny_columns=frozenset({"ssn"}),
                    row_filters=("tenant_id = 42",),
                )
            }
        )
        decision, visible = resolve_read_scope(policy, ORDERS, COLUMNS)
        assert "ssn" not in visible
        assert decision.row_filters == ("tenant_id = 42",)

    def test_denied_action_raises(self):
        policy = AccessPolicy()  # deny by default
        with pytest.raises(AccessDenied):
            resolve_read_scope(policy, ORDERS, COLUMNS)

    def test_write_action_denied_when_only_read_granted(self):
        policy = AccessPolicy(objects={ORDERS: ObjectPolicy(permission=Permission.READ)})
        with pytest.raises(AccessDenied):
            resolve_read_scope(policy, ORDERS, COLUMNS, Action.WRITE)

    def test_fully_masked_object_is_denied(self):
        # Readable object, but every column denied -> deny (no valid projection).
        policy = AccessPolicy(
            objects={
                ORDERS: ObjectPolicy(
                    permission=Permission.READ,
                    allow_columns=frozenset(),  # empty allow-list == nothing visible
                )
            }
        )
        with pytest.raises(AccessDenied):
            resolve_read_scope(policy, ORDERS, COLUMNS)

    def test_allow_list_naming_only_absent_columns_is_denied(self):
        policy = AccessPolicy(
            objects={
                ORDERS: ObjectPolicy(
                    permission=Permission.READ,
                    allow_columns=frozenset({"not_a_real_column"}),
                )
            }
        )
        with pytest.raises(AccessDenied):
            resolve_read_scope(policy, ORDERS, COLUMNS)


# ---------------------------------------------------------------------------
# The port default — dialect-native code is NOT in db-core
# ---------------------------------------------------------------------------

class TestPortDefault:
    def test_default_apply_access_policy_raises_not_implemented(self):
        port = AccessPolicyPort()
        policy = AccessPolicy(objects={ORDERS: ObjectPolicy(permission=Permission.READ)})
        with pytest.raises(NotImplementedError) as exc:
            port.apply_access_policy(ORDERS, policy, COLUMNS)
        # The message must point the reader at the per-DB driver.
        assert "per-DB driver" in str(exc.value)

    def test_default_port_still_matches_the_protocol(self):
        # A subclass that overrides apply_access_policy structurally satisfies
        # SupportsAccessPolicy; the isinstance gate is how callers detect it.
        assert isinstance(AccessPolicyPort(), SupportsAccessPolicy)


# ─── resolve_subject: the shared binder gate ──────────────────────────


class TestResolveSubject:
    def test_no_template_means_no_subject_needed(self):
        from datalic_db_core import resolve_subject

        assert resolve_subject(("region = 'EU'",), None) is None
        # A provided-but-unused subject is ignored, not an error.
        assert resolve_subject(("region = 'EU'",), "42") is None

    def test_template_with_valid_subject_returns_it(self):
        from datalic_db_core import resolve_subject

        assert resolve_subject(("tenant_id = :subject",), "42") == "42"

    def test_template_without_subject_fails_closed(self):
        from datalic_db_core import AccessDenied, resolve_subject

        with pytest.raises(AccessDenied):
            resolve_subject(("tenant_id = :subject",), None)

    def test_template_with_unsafe_subject_fails_closed(self):
        from datalic_db_core import AccessDenied, resolve_subject

        with pytest.raises(AccessDenied):
            resolve_subject(("tenant_id = :subject",), "42' OR '1'='1")
