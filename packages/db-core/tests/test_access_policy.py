"""Tests for the AccessPolicy model and its pure evaluator.

Pins the three safety invariants a front door relies on:
- deny-by-default: an object the policy never names is denied;
- scope narrowing: applying a scope can only remove access, never add it;
- unknown action raises instead of silently allowing.
"""

import pytest

from datalic_db_core import (
    AccessPolicy,
    Action,
    Decision,
    ObjectPolicy,
    ObjectRef,
    Permission,
    evaluate,
)


ORDERS = ObjectRef(database="analytics", schema="public", name="orders")
SECRETS = ObjectRef(database="analytics", schema="public", name="secrets")


# ---------------------------------------------------------------------------
# Deny by default
# ---------------------------------------------------------------------------

class TestDenyByDefault:
    def test_empty_policy_denies_read(self):
        policy = AccessPolicy()
        decision = evaluate(policy, ORDERS, Action.READ)
        assert decision.allowed is False
        assert decision.permission is Permission.NONE

    def test_empty_policy_denies_write(self):
        policy = AccessPolicy()
        assert evaluate(policy, ORDERS, Action.WRITE).allowed is False

    def test_object_not_named_is_denied(self):
        policy = AccessPolicy(
            objects={ORDERS: ObjectPolicy(permission=Permission.READ)}
        )
        # SECRETS is never listed -> falls to the deny-by-default floor.
        assert evaluate(policy, SECRETS, Action.READ).allowed is False

    def test_default_permission_none_is_the_floor(self):
        policy = AccessPolicy(default_permission=Permission.NONE)
        assert evaluate(policy, SECRETS, Action.READ).allowed is False

    def test_read_grant_allows_read_but_not_write(self):
        policy = AccessPolicy(
            objects={ORDERS: ObjectPolicy(permission=Permission.READ)}
        )
        assert evaluate(policy, ORDERS, Action.READ).allowed is True
        assert evaluate(policy, ORDERS, Action.WRITE).allowed is False

    def test_write_grant_allows_both(self):
        policy = AccessPolicy(
            objects={ORDERS: ObjectPolicy(permission=Permission.WRITE)}
        )
        assert evaluate(policy, ORDERS, Action.READ).allowed is True
        assert evaluate(policy, ORDERS, Action.WRITE).allowed is True


# ---------------------------------------------------------------------------
# Columns and row filters surface on the decision
# ---------------------------------------------------------------------------

class TestColumnsAndFilters:
    def test_allow_list_hides_unlisted_columns(self):
        grant = ObjectPolicy(
            permission=Permission.READ, allow_columns=frozenset({"id", "region"})
        )
        decision = evaluate(AccessPolicy(objects={ORDERS: grant}), ORDERS, Action.READ)
        assert decision.column_allowed("id") is True
        assert decision.column_allowed("secret_total") is False

    def test_deny_list_wins_over_allow(self):
        grant = ObjectPolicy(
            permission=Permission.READ,
            allow_columns=frozenset({"id", "ssn"}),
            deny_columns=frozenset({"ssn"}),
        )
        decision = evaluate(AccessPolicy(objects={ORDERS: grant}), ORDERS, Action.READ)
        assert decision.column_allowed("id") is True
        assert decision.column_allowed("ssn") is False

    def test_none_allow_means_all_columns(self):
        grant = ObjectPolicy(permission=Permission.READ)
        decision = evaluate(AccessPolicy(objects={ORDERS: grant}), ORDERS, Action.READ)
        assert decision.allow_columns is None
        assert decision.column_allowed("anything") is True

    def test_row_filters_carry_to_decision(self):
        grant = ObjectPolicy(
            permission=Permission.READ, row_filters=("tenant_id = 42",)
        )
        decision = evaluate(AccessPolicy(objects={ORDERS: grant}), ORDERS, Action.READ)
        assert decision.row_filters == ("tenant_id = 42",)

    def test_decision_is_a_decision(self):
        decision = evaluate(AccessPolicy(), ORDERS, Action.READ)
        assert isinstance(decision, Decision)


# ---------------------------------------------------------------------------
# Scope narrowing — can only restrict, never widen
# ---------------------------------------------------------------------------

class TestScopeNarrowing:
    def test_narrowing_lowers_permission(self):
        base = AccessPolicy(objects={ORDERS: ObjectPolicy(permission=Permission.WRITE)})
        scope = AccessPolicy(objects={ORDERS: ObjectPolicy(permission=Permission.READ)})
        narrowed = base.narrow(scope)
        assert evaluate(narrowed, ORDERS, Action.READ).allowed is True
        assert evaluate(narrowed, ORDERS, Action.WRITE).allowed is False

    def test_scope_cannot_widen_permission(self):
        # Base grants only READ; scope "grants" WRITE — the widening is ignored.
        base = AccessPolicy(objects={ORDERS: ObjectPolicy(permission=Permission.READ)})
        scope = AccessPolicy(objects={ORDERS: ObjectPolicy(permission=Permission.WRITE)})
        narrowed = base.narrow(scope)
        assert evaluate(narrowed, ORDERS, Action.WRITE).allowed is False
        assert narrowed.policy_for(ORDERS).permission is Permission.READ

    def test_scope_cannot_add_unlisted_object(self):
        # Base grants READ on ORDERS only. A scope that grants WRITE on SECRETS
        # must not introduce access to SECRETS the base never had.
        base = AccessPolicy(objects={ORDERS: ObjectPolicy(permission=Permission.READ)})
        scope = AccessPolicy(
            objects={SECRETS: ObjectPolicy(permission=Permission.WRITE)}
        )
        narrowed = base.narrow(scope)
        assert evaluate(narrowed, SECRETS, Action.READ).allowed is False

    def test_scope_default_locks_down_unnamed_objects(self):
        # Scope names nothing and defaults to NONE -> everything the base
        # granted is silently locked down.
        base = AccessPolicy(objects={ORDERS: ObjectPolicy(permission=Permission.WRITE)})
        scope = AccessPolicy(default_permission=Permission.NONE)
        narrowed = base.narrow(scope)
        assert evaluate(narrowed, ORDERS, Action.READ).allowed is False

    def test_narrowing_intersects_column_allow_lists(self):
        base = AccessPolicy(
            objects={
                ORDERS: ObjectPolicy(
                    permission=Permission.READ,
                    allow_columns=frozenset({"id", "region", "total"}),
                )
            }
        )
        scope = AccessPolicy(
            objects={
                ORDERS: ObjectPolicy(
                    permission=Permission.READ,
                    allow_columns=frozenset({"id", "region", "ssn"}),
                )
            }
        )
        narrowed = base.narrow(scope)
        assert narrowed.policy_for(ORDERS).allow_columns == frozenset({"id", "region"})
        # 'ssn' was not in the base allow-list; the scope cannot re-add it.
        decision = evaluate(narrowed, ORDERS, Action.READ)
        assert decision.column_allowed("ssn") is False
        assert decision.column_allowed("total") is False

    def test_scope_none_allow_does_not_widen_base_allow(self):
        # Base restricts columns; scope allows all (None). Intersection keeps base.
        base = AccessPolicy(
            objects={
                ORDERS: ObjectPolicy(
                    permission=Permission.READ, allow_columns=frozenset({"id"})
                )
            }
        )
        scope = AccessPolicy(
            objects={ORDERS: ObjectPolicy(permission=Permission.READ)}
        )
        narrowed = base.narrow(scope)
        assert narrowed.policy_for(ORDERS).allow_columns == frozenset({"id"})

    def test_narrowing_unions_column_deny_lists(self):
        base = AccessPolicy(
            objects={
                ORDERS: ObjectPolicy(
                    permission=Permission.READ, deny_columns=frozenset({"ssn"})
                )
            }
        )
        scope = AccessPolicy(
            objects={
                ORDERS: ObjectPolicy(
                    permission=Permission.READ, deny_columns=frozenset({"salary"})
                )
            }
        )
        narrowed = base.narrow(scope)
        assert narrowed.policy_for(ORDERS).deny_columns == frozenset({"ssn", "salary"})

    def test_narrowing_concatenates_row_filters(self):
        base = AccessPolicy(
            objects={
                ORDERS: ObjectPolicy(
                    permission=Permission.READ, row_filters=("tenant_id = 42",)
                )
            }
        )
        scope = AccessPolicy(
            objects={
                ORDERS: ObjectPolicy(
                    permission=Permission.READ, row_filters=("deleted = false",)
                )
            }
        )
        narrowed = base.narrow(scope)
        assert narrowed.policy_for(ORDERS).row_filters == (
            "tenant_id = 42",
            "deleted = false",
        )


# ---------------------------------------------------------------------------
# Unknown action raises (exhaustive dispatch, fail-closed)
# ---------------------------------------------------------------------------

class TestUnknownAction:
    def test_unknown_string_action_raises(self):
        with pytest.raises(ValueError, match="unknown action: delete"):
            evaluate(AccessPolicy(), ORDERS, "delete")

    def test_unknown_object_action_raises(self):
        sentinel = object()
        with pytest.raises(ValueError, match="unknown action"):
            evaluate(AccessPolicy(), ORDERS, sentinel)  # type: ignore[arg-type]

    def test_known_string_actions_are_coerced(self):
        policy = AccessPolicy(objects={ORDERS: ObjectPolicy(permission=Permission.READ)})
        assert evaluate(policy, ORDERS, "read").allowed is True
        assert evaluate(policy, ORDERS, "write").allowed is False


# ─── schema-level rules: object rule > schema rule > default ─────────


class TestSchemaRules:
    def _policy(self):
        from datalic_db_core import SchemaRef

        return AccessPolicy(
            objects={
                ObjectRef(database="app", schema="internal", name="audit"): ObjectPolicy(
                    permission=Permission.READ
                ),
            },
            schemas={
                SchemaRef(database="app", schema="analytics"): ObjectPolicy(
                    permission=Permission.READ,
                    row_filters=("tenant_id = 42",),
                ),
                SchemaRef(database="app", schema="internal"): ObjectPolicy(
                    permission=Permission.NONE
                ),
            },
            default_permission=Permission.NONE,
        )

    def test_schema_rule_grants_every_object_in_the_schema(self):
        policy = self._policy()
        for name in ("orders", "events", "anything_at_all"):
            obj = ObjectRef(database="app", schema="analytics", name=name)
            decision = evaluate(policy, obj, Action.READ)
            assert decision.allowed
            assert decision.row_filters == ("tenant_id = 42",)

    def test_schema_rule_denies_every_object_in_a_denied_schema(self):
        policy = self._policy()
        obj = ObjectRef(database="app", schema="internal", name="secrets")
        assert not evaluate(policy, obj, Action.READ).allowed

    def test_object_rule_beats_its_schema_rule(self):
        policy = self._policy()
        obj = ObjectRef(database="app", schema="internal", name="audit")
        assert evaluate(policy, obj, Action.READ).allowed

    def test_unlisted_schema_falls_to_default(self):
        policy = self._policy()
        obj = ObjectRef(database="app", schema="public", name="orders")
        assert not evaluate(policy, obj, Action.READ).allowed

    def test_schemaless_object_never_matches_a_schema_rule(self):
        policy = self._policy()
        obj = ObjectRef(database="app", name="orders", schema=None)
        assert not evaluate(policy, obj, Action.READ).allowed

    def test_schema_rule_in_another_database_does_not_apply(self):
        policy = self._policy()
        obj = ObjectRef(database="other", schema="analytics", name="orders")
        assert not evaluate(policy, obj, Action.READ).allowed

    def test_narrow_intersects_schema_rules(self):
        from datalic_db_core import SchemaRef

        base = self._policy()
        scope = AccessPolicy(
            schemas={
                SchemaRef(database="app", schema="analytics"): ObjectPolicy(
                    permission=Permission.READ,
                    deny_columns=frozenset({"ssn"}),
                ),
            },
            default_permission=Permission.NONE,
        )
        narrowed = base.narrow(scope)
        obj = ObjectRef(database="app", schema="analytics", name="orders")
        decision = evaluate(narrowed, obj, Action.READ)
        assert decision.allowed
        assert decision.row_filters == ("tenant_id = 42",)   # kept from base
        assert "ssn" in decision.deny_columns                # added by scope

    def test_narrow_never_widens_a_denied_schema(self):
        from datalic_db_core import SchemaRef

        base = self._policy()
        scope = AccessPolicy(
            schemas={
                SchemaRef(database="app", schema="internal"): ObjectPolicy(
                    permission=Permission.WRITE
                ),
            },
            default_permission=Permission.WRITE,
        )
        narrowed = base.narrow(scope)
        obj = ObjectRef(database="app", schema="internal", name="secrets")
        assert not evaluate(narrowed, obj, Action.READ).allowed

    def test_policy_without_schemas_behaves_as_before(self):
        policy = AccessPolicy(
            objects={
                ObjectRef(database="app", name="orders"): ObjectPolicy(
                    permission=Permission.READ
                ),
            },
        )
        assert evaluate(
            policy, ObjectRef(database="app", name="orders"), Action.READ
        ).allowed
        assert not evaluate(
            policy, ObjectRef(database="app", name="other"), Action.READ
        ).allowed


# ─── subject templating vocabulary ────────────────────────────────────


class TestSubjectTemplates:
    def test_placeholder_is_detected_as_a_whole_token(self):
        from datalic_db_core import filter_requires_subject

        assert filter_requires_subject("tenant_id = :subject")
        assert filter_requires_subject('{"tenant_id": ":subject"}')
        # Not a placeholder: longer identifier, or part of a word.
        assert not filter_requires_subject("kind = ':subject_type'")
        assert not filter_requires_subject("region = 'EU'")

    def test_policy_requires_subject_scans_objects_and_schemas(self):
        from datalic_db_core import SchemaRef, policy_requires_subject

        assert not policy_requires_subject(AccessPolicy())
        assert policy_requires_subject(AccessPolicy(objects={
            ObjectRef(database="app", name="orders"): ObjectPolicy(
                permission=Permission.READ, row_filters=("tenant_id = :subject",),
            ),
        }))
        assert policy_requires_subject(AccessPolicy(schemas={
            SchemaRef(database="app", schema="analytics"): ObjectPolicy(
                permission=Permission.READ, row_filters=("tenant_id = :subject",),
            ),
        }))

    def test_valid_subjects_pass(self):
        from datalic_db_core import validate_subject

        for good in ("42", "tenant_42", "org.acme", "a@b.co", "ns:7", "A-1"):
            assert validate_subject(good) == good

    def test_unsafe_subjects_are_refused(self):
        from datalic_db_core import validate_subject

        for bad in ("", "a" * 129, "42' OR '1'='1", 'x"y', "a b", "a\\b",
                    "x;drop", "(select 1)", None, 42):
            try:
                validate_subject(bad)  # type: ignore[arg-type]
                raise AssertionError(f"expected refusal for {bad!r}")
            except ValueError:
                pass


# --- Column masking (MaskStyle) ----------------------------------------------

from datalic_db_core.access_policy import MaskStyle  # noqa: E402


def _mask_policy(**grant):
    base = dict(permission=Permission.READ)
    base.update(grant)
    return AccessPolicy(objects={
        ObjectRef(database="app", name="orders"): ObjectPolicy(**base),
    })


def test_masked_column_appears_and_carries_its_style():
    policy = _mask_policy(mask_columns={"email": MaskStyle.HASH})
    decision = evaluate(policy, ObjectRef(database="app", name="orders"), Action.READ)
    assert decision.column_allowed("email") is True
    assert decision.column_mask("email") is MaskStyle.HASH
    assert decision.column_mask("region") is None


def test_deny_wins_over_mask():
    policy = _mask_policy(
        deny_columns=frozenset({"email"}),
        mask_columns={"email": MaskStyle.HASH},
    )
    decision = evaluate(policy, ObjectRef(database="app", name="orders"), Action.READ)
    assert decision.column_allowed("email") is False
    assert decision.column_mask("email") is None


def test_mask_wins_over_allow_list():
    policy = _mask_policy(
        allow_columns=frozenset({"region"}),
        mask_columns={"email": MaskStyle.REDACT},
    )
    decision = evaluate(policy, ObjectRef(database="app", name="orders"), Action.READ)
    assert decision.column_allowed("region") is True
    assert decision.column_allowed("email") is True
    assert decision.column_allowed("ssn") is False


def test_narrow_unions_masks_and_keeps_the_stricter_style():
    base = _mask_policy(mask_columns={"email": MaskStyle.HASH})
    scope = _mask_policy(mask_columns={"email": MaskStyle.NULL, "phone": MaskStyle.REDACT})
    narrowed = base.narrow(scope)
    grant = narrowed.policy_for(ObjectRef(database="app", name="orders"))
    assert grant.mask_columns["email"] is MaskStyle.NULL
    assert grant.mask_columns["phone"] is MaskStyle.REDACT


def test_narrow_drops_a_mask_when_the_other_side_denies_the_column():
    base = _mask_policy(mask_columns={"email": MaskStyle.HASH})
    scope = _mask_policy(deny_columns=frozenset({"email"}))
    narrowed = base.narrow(scope)
    grant = narrowed.policy_for(ObjectRef(database="app", name="orders"))
    assert "email" in grant.deny_columns
    assert "email" not in grant.mask_columns


def test_resolve_read_scope_refuses_an_unsupported_mask_style():
    from datalic_db_core import AccessDenied, resolve_read_scope
    policy = _mask_policy(mask_columns={"email": MaskStyle.HASH})
    obj = ObjectRef(database="app", name="orders")
    with pytest.raises(AccessDenied):
        resolve_read_scope(policy, obj, ["region", "email"])
    decision, visible = resolve_read_scope(
        policy, obj, ["region", "email"], supported_masks={MaskStyle.HASH},
    )
    assert "email" in visible
    assert decision.column_mask("email") is MaskStyle.HASH
