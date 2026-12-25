"""PostgreSQL SupportsAccessPolicy — native SQL scoped by an AccessPolicy.

No live DB: ``apply_access_policy`` is a pure SQL builder, so these tests assert
on the emitted statement. The two guarantees the driver must uphold are pinned
directly against the SQL string:

- a denied column NEVER appears in the SELECT projection (column mask);
- every policy row filter is AND-ed into the WHERE clause (row filter);
- a denied read raises AccessDenied instead of emitting SQL (fail-closed).
"""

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
from datalic_postgresql.connector import PostgreSQLConnector


ORDERS = ObjectRef(database="analytics", schema="public", name="orders")
COLUMNS = ["id", "customer_id", "email", "ssn", "total"]


def _connector() -> PostgreSQLConnector:
    return PostgreSQLConnector({"schema": "public"})


def test_connector_satisfies_the_protocol():
    assert isinstance(_connector(), SupportsAccessPolicy)


def test_denied_column_never_appears_in_projection():
    policy = AccessPolicy(
        objects={
            ORDERS: ObjectPolicy(
                permission=Permission.READ,
                deny_columns=frozenset({"ssn"}),
            )
        }
    )
    sql = _connector().apply_access_policy(ORDERS, policy, COLUMNS)
    assert "ssn" not in sql
    assert sql.startswith(
        'SELECT "id", "customer_id", "email", "total" FROM "public"."orders"'
    )


def test_allow_list_projection_lists_only_allowed_columns():
    policy = AccessPolicy(
        objects={
            ORDERS: ObjectPolicy(
                permission=Permission.READ,
                allow_columns=frozenset({"id", "total"}),
            )
        }
    )
    sql = _connector().apply_access_policy(ORDERS, policy, COLUMNS)
    # Only allowed columns, and never a wildcard that would leak denied ones.
    assert '"email"' not in sql
    assert '"ssn"' not in sql
    assert "*" not in sql
    assert sql == 'SELECT "id", "total" FROM "public"."orders"'


def test_projection_is_never_select_star():
    policy = AccessPolicy(objects={ORDERS: ObjectPolicy(permission=Permission.READ)})
    sql = _connector().apply_access_policy(ORDERS, policy, COLUMNS)
    assert "SELECT *" not in sql
    for col in COLUMNS:
        assert f'"{col}"' in sql


def test_row_filter_is_injected_into_where():
    policy = AccessPolicy(
        objects={
            ORDERS: ObjectPolicy(
                permission=Permission.READ,
                row_filters=("tenant_id = 42",),
            )
        }
    )
    sql = _connector().apply_access_policy(ORDERS, policy, COLUMNS)
    assert "WHERE (tenant_id = 42)" in sql


def test_multiple_row_filters_are_anded_and_parenthesized():
    policy = AccessPolicy(
        objects={
            ORDERS: ObjectPolicy(
                permission=Permission.READ,
                row_filters=("tenant_id = 42", "region = 'EU' OR region = 'UK'"),
            )
        }
    )
    sql = _connector().apply_access_policy(ORDERS, policy, COLUMNS)
    # Each filter parenthesized so an inner OR can't widen the conjunction.
    assert "WHERE (tenant_id = 42) AND (region = 'EU' OR region = 'UK')" in sql


def test_column_mask_and_row_filter_combine():
    policy = AccessPolicy(
        objects={
            ORDERS: ObjectPolicy(
                permission=Permission.READ,
                deny_columns=frozenset({"ssn"}),
                row_filters=("tenant_id = 42",),
            )
        }
    )
    sql = _connector().apply_access_policy(ORDERS, policy, COLUMNS)
    assert "ssn" not in sql
    assert 'SELECT "id", "customer_id", "email", "total"' in sql
    assert "WHERE (tenant_id = 42)" in sql


def test_no_filters_emits_no_where():
    policy = AccessPolicy(objects={ORDERS: ObjectPolicy(permission=Permission.READ)})
    sql = _connector().apply_access_policy(ORDERS, policy, COLUMNS)
    assert "WHERE" not in sql


def test_denied_read_raises_and_emits_no_sql():
    policy = AccessPolicy()  # deny by default
    with pytest.raises(AccessDenied):
        _connector().apply_access_policy(ORDERS, policy, COLUMNS)


def test_fully_masked_object_raises():
    policy = AccessPolicy(
        objects={
            ORDERS: ObjectPolicy(
                permission=Permission.READ,
                allow_columns=frozenset(),  # nothing visible
            )
        }
    )
    with pytest.raises(AccessDenied):
        _connector().apply_access_policy(ORDERS, policy, COLUMNS)


def test_write_action_denied_when_only_read_granted():
    policy = AccessPolicy(objects={ORDERS: ObjectPolicy(permission=Permission.READ)})
    with pytest.raises(AccessDenied):
        _connector().apply_access_policy(ORDERS, policy, COLUMNS, Action.WRITE)


def test_object_without_schema_uses_connection_default():
    obj = ObjectRef(database="analytics", name="orders")  # no schema
    policy = AccessPolicy(objects={obj: ObjectPolicy(permission=Permission.READ)})
    sql = _connector().apply_access_policy(obj, policy, ["id"])
    assert 'FROM "public"."orders"' in sql


# ── Subject-templated row filters (:subject binding) ────────────────────


def _templated_policy(*filters: str) -> AccessPolicy:
    return AccessPolicy(
        objects={
            ORDERS: ObjectPolicy(
                permission=Permission.READ,
                row_filters=filters or ("tenant_id = :subject",),
            )
        }
    )


def test_subject_is_bound_as_a_quoted_literal():
    sql = _connector().apply_access_policy(
        ORDERS, _templated_policy(), COLUMNS, subject="42"
    )
    assert "WHERE (tenant_id = '42')" in sql
    assert ":subject" not in sql


def test_every_placeholder_occurrence_is_bound():
    sql = _connector().apply_access_policy(
        ORDERS,
        _templated_policy(
            "tenant_id = :subject OR owner_id = :subject",
            "created_by = :subject",
        ),
        COLUMNS,
        subject="acme.co",
    )
    assert (
        "WHERE (tenant_id = 'acme.co' OR owner_id = 'acme.co') "
        "AND (created_by = 'acme.co')" in sql
    )
    assert ":subject" not in sql


def test_templated_filter_without_subject_is_denied():
    with pytest.raises(AccessDenied):
        _connector().apply_access_policy(ORDERS, _templated_policy(), COLUMNS)


def test_unsafe_subject_is_denied_never_escaped():
    with pytest.raises(AccessDenied):
        _connector().apply_access_policy(
            ORDERS, _templated_policy(), COLUMNS, subject="42' OR '1'='1"
        )


def test_non_templated_filters_are_unchanged_even_with_a_subject():
    # Pin: a literal filter passes through byte-for-byte whether or not a
    # subject arrives — binding happens only where a template asks for it.
    policy = AccessPolicy(
        objects={
            ORDERS: ObjectPolicy(
                permission=Permission.READ,
                row_filters=("tenant_id = 42", "region = 'EU' OR region = 'UK'"),
            )
        }
    )
    with_subject = _connector().apply_access_policy(
        ORDERS, policy, COLUMNS, subject="7"
    )
    without_subject = _connector().apply_access_policy(ORDERS, policy, COLUMNS)
    assert with_subject == without_subject
    assert "WHERE (tenant_id = 42) AND (region = 'EU' OR region = 'UK')" in with_subject


def test_subject_kind_token_is_not_the_placeholder():
    # ':subject_kind' is a longer token — whole-token semantics must leave
    # it untouched while binding the real ':subject' next to it.
    sql = _connector().apply_access_policy(
        ORDERS,
        _templated_policy("tenant_id = :subject AND kind = :subject_kind"),
        COLUMNS,
        subject="42",
    )
    assert "tenant_id = '42'" in sql
    assert ":subject_kind" in sql


def test_filter_with_only_subject_kind_needs_no_subject():
    # A filter whose only ':subject...' token is ':subject_kind' is NOT
    # templated: it must run without a subject and stay verbatim.
    sql = _connector().apply_access_policy(
        ORDERS, _templated_policy("kind = :subject_kind"), COLUMNS
    )
    assert "WHERE (kind = :subject_kind)" in sql


def test_governed_denied_namespaces_are_declared_and_refused():
    """The dialect declares its system namespaces for the governed exec
    path's shared refusal. System catalogs are never in the driver's
    object listing, so the governed object scan alone cannot block
    them — a query touching only these would otherwise run unscoped and
    could reveal objects the access policy hides."""
    import pytest as _pytest

    from datalic_db_core import AccessDenied, assert_no_denied_namespaces

    from datalic_postgresql.access_policy import (
        GOVERNED_DENIED_NAMESPACES,
        PostgresAccessPolicyMixin,
    )

    assert PostgresAccessPolicyMixin.governed_denied_namespaces == GOVERNED_DENIED_NAMESPACES
    assert len(GOVERNED_DENIED_NAMESPACES) > 0
    with _pytest.raises(AccessDenied):
        assert_no_denied_namespaces("SELECT * FROM pg_catalog.pg_tables", GOVERNED_DENIED_NAMESPACES)


# --- Column masking styles ---------------------------------------------------

from datalic_db_core import MaskStyle  # noqa: E402


def test_hash_mask_emits_a_deterministic_sha256_projection():
    policy = AccessPolicy(objects={
        ORDERS: ObjectPolicy(
            permission=Permission.READ,
            mask_columns={"email": MaskStyle.HASH},
        )
    })
    sql = _connector().apply_access_policy(ORDERS, policy, COLUMNS)
    # The raw column value never leaves the driver — only its hash, aliased
    # back to the column name so joins/grouping still resolve.
    assert 'encode(sha256("email"::text::bytea), \'hex\') AS "email"' in sql
    # Unmasked columns are plain identifiers.
    assert '"total"' in sql


def test_redact_mask_emits_a_fixed_literal():
    policy = AccessPolicy(objects={
        ORDERS: ObjectPolicy(
            permission=Permission.READ,
            mask_columns={"email": MaskStyle.REDACT},
        )
    })
    sql = _connector().apply_access_policy(ORDERS, policy, COLUMNS)
    assert '\'***\' AS "email"' in sql


def test_last4_mask_emits_a_right_slice():
    policy = AccessPolicy(objects={
        ORDERS: ObjectPolicy(
            permission=Permission.READ,
            mask_columns={"ssn": MaskStyle.LAST4},
        )
    })
    sql = _connector().apply_access_policy(ORDERS, policy, COLUMNS)
    assert '(\'****\' || right("ssn"::text, 4)) AS "ssn"' in sql


def test_null_mask_emits_a_typed_null():
    policy = AccessPolicy(objects={
        ORDERS: ObjectPolicy(
            permission=Permission.READ,
            mask_columns={"email": MaskStyle.NULL},
        )
    })
    sql = _connector().apply_access_policy(ORDERS, policy, COLUMNS)
    assert 'NULL AS "email"' in sql


def test_masked_column_still_appears_but_deny_wins():
    """A column both masked and denied is denied — never in the projection."""
    policy = AccessPolicy(objects={
        ORDERS: ObjectPolicy(
            permission=Permission.READ,
            deny_columns=frozenset({"email"}),
            mask_columns={"email": MaskStyle.HASH},
        )
    })
    sql = _connector().apply_access_policy(ORDERS, policy, COLUMNS)
    assert "email" not in sql
