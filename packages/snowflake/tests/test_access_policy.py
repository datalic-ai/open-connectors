"""Snowflake SupportsAccessPolicy — native SQL scoped by an AccessPolicy.

No live DB: ``apply_access_policy`` is a pure SQL builder, so these tests assert
on the emitted statement. Identifiers in the fixtures are UPPERCASE — the form
Snowflake stores by default and ``list_tables`` returns — and the composed SQL
must quote them so Snowflake keeps them verbatim instead of re-folding. The
guarantees the driver must uphold are pinned directly against the SQL string:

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
from datalic_snowflake.connector import SnowflakeConnector


ORDERS = ObjectRef(database="ANALYTICS", schema="PUBLIC", name="ORDERS")
COLUMNS = ["ID", "CUSTOMER_ID", "EMAIL", "SSN", "TOTAL"]


def _connector() -> SnowflakeConnector:
    return SnowflakeConnector({"schema": "PUBLIC"})


def test_connector_satisfies_the_protocol():
    assert isinstance(_connector(), SupportsAccessPolicy)


def test_denied_column_never_appears_in_projection():
    policy = AccessPolicy(
        objects={
            ORDERS: ObjectPolicy(
                permission=Permission.READ,
                deny_columns=frozenset({"SSN"}),
            )
        }
    )
    sql = _connector().apply_access_policy(ORDERS, policy, COLUMNS)
    assert "SSN" not in sql
    assert sql.startswith(
        'SELECT "ID", "CUSTOMER_ID", "EMAIL", "TOTAL" '
        'FROM "ANALYTICS"."PUBLIC"."ORDERS"'
    )


def test_allow_list_projection_lists_only_allowed_columns():
    policy = AccessPolicy(
        objects={
            ORDERS: ObjectPolicy(
                permission=Permission.READ,
                allow_columns=frozenset({"ID", "TOTAL"}),
            )
        }
    )
    sql = _connector().apply_access_policy(ORDERS, policy, COLUMNS)
    # Only allowed columns, and never a wildcard that would leak denied ones.
    assert '"EMAIL"' not in sql
    assert '"SSN"' not in sql
    assert "*" not in sql
    assert sql == 'SELECT "ID", "TOTAL" FROM "ANALYTICS"."PUBLIC"."ORDERS"'


def test_projection_is_never_select_star():
    policy = AccessPolicy(objects={ORDERS: ObjectPolicy(permission=Permission.READ)})
    sql = _connector().apply_access_policy(ORDERS, policy, COLUMNS)
    assert "SELECT *" not in sql
    for col in COLUMNS:
        assert f'"{col}"' in sql


def test_identifiers_are_quoted_case_preserved():
    # Snowflake folds unquoted identifiers to UPPERCASE; a case-sensitive
    # (stored-lowercase) name must come out double-quoted verbatim or the
    # scoped SELECT would target a different object.
    obj = ObjectRef(database="ANALYTICS", schema="PUBLIC", name="Orders")
    policy = AccessPolicy(objects={obj: ObjectPolicy(permission=Permission.READ)})
    sql = _connector().apply_access_policy(obj, policy, ["Id", "Total"])
    assert sql == 'SELECT "Id", "Total" FROM "ANALYTICS"."PUBLIC"."Orders"'


def test_row_filter_is_injected_into_where():
    policy = AccessPolicy(
        objects={
            ORDERS: ObjectPolicy(
                permission=Permission.READ,
                row_filters=("TENANT_ID = 42",),
            )
        }
    )
    sql = _connector().apply_access_policy(ORDERS, policy, COLUMNS)
    assert "WHERE (TENANT_ID = 42)" in sql


def test_multiple_row_filters_are_anded_and_parenthesized():
    policy = AccessPolicy(
        objects={
            ORDERS: ObjectPolicy(
                permission=Permission.READ,
                row_filters=("TENANT_ID = 42", "STATUS = 'A' OR STATUS = 'B'"),
            )
        }
    )
    sql = _connector().apply_access_policy(ORDERS, policy, COLUMNS)
    # Each filter parenthesized so an inner OR can't widen the conjunction.
    assert "WHERE (TENANT_ID = 42) AND (STATUS = 'A' OR STATUS = 'B')" in sql


def test_column_mask_and_row_filter_combine():
    policy = AccessPolicy(
        objects={
            ORDERS: ObjectPolicy(
                permission=Permission.READ,
                deny_columns=frozenset({"SSN"}),
                row_filters=("TENANT_ID = 42",),
            )
        }
    )
    sql = _connector().apply_access_policy(ORDERS, policy, COLUMNS)
    assert "SSN" not in sql
    assert 'SELECT "ID", "CUSTOMER_ID", "EMAIL", "TOTAL"' in sql
    assert "WHERE (TENANT_ID = 42)" in sql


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
    obj = ObjectRef(database="ANALYTICS", name="ORDERS")  # no schema
    policy = AccessPolicy(objects={obj: ObjectPolicy(permission=Permission.READ)})
    sql = _connector().apply_access_policy(obj, policy, ["ID"])
    assert 'FROM "ANALYTICS"."PUBLIC"."ORDERS"' in sql


def test_object_without_database_falls_back_to_two_part_name():
    # list_tables emits the two-part "SCHEMA"."TABLE" form when the session
    # tracks no database; the scoped SELECT must match that convention.
    obj = ObjectRef(database="", schema="PUBLIC", name="ORDERS")
    policy = AccessPolicy(objects={obj: ObjectPolicy(permission=Permission.READ)})
    sql = _connector().apply_access_policy(obj, policy, ["ID"])
    assert 'FROM "PUBLIC"."ORDERS"' in sql


def test_connector_database_config_qualifies_three_part():
    # When the object carries no database but the connector session does,
    # the scoped SELECT uses the same three-part form list_tables emits.
    conn = SnowflakeConnector({"schema": "PUBLIC", "database": "ANALYTICS"})
    obj = ObjectRef(database="", schema="PUBLIC", name="ORDERS")
    policy = AccessPolicy(objects={obj: ObjectPolicy(permission=Permission.READ)})
    sql = conn.apply_access_policy(obj, policy, ["ID"])
    assert 'FROM "ANALYTICS"."PUBLIC"."ORDERS"' in sql


# ── Subject-templated row filters (:subject binding) ────────────────────


def _templated_policy(*filters: str) -> AccessPolicy:
    return AccessPolicy(
        objects={
            ORDERS: ObjectPolicy(
                permission=Permission.READ,
                row_filters=filters or ("TENANT_ID = :subject",),
            )
        }
    )


def test_subject_is_bound_as_a_quoted_literal():
    sql = _connector().apply_access_policy(
        ORDERS, _templated_policy(), COLUMNS, subject="42"
    )
    assert "WHERE (TENANT_ID = '42')" in sql
    assert ":subject" not in sql


def test_every_placeholder_occurrence_is_bound():
    sql = _connector().apply_access_policy(
        ORDERS,
        _templated_policy(
            "TENANT_ID = :subject OR OWNER_ID = :subject",
            "CREATED_BY = :subject",
        ),
        COLUMNS,
        subject="acme.co",
    )
    assert (
        "WHERE (TENANT_ID = 'acme.co' OR OWNER_ID = 'acme.co') "
        "AND (CREATED_BY = 'acme.co')" in sql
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
                row_filters=("TENANT_ID = 42", "STATUS = 'A' OR STATUS = 'B'"),
            )
        }
    )
    with_subject = _connector().apply_access_policy(
        ORDERS, policy, COLUMNS, subject="7"
    )
    without_subject = _connector().apply_access_policy(ORDERS, policy, COLUMNS)
    assert with_subject == without_subject
    assert "WHERE (TENANT_ID = 42) AND (STATUS = 'A' OR STATUS = 'B')" in with_subject


def test_subject_kind_token_is_not_the_placeholder():
    # ':subject_kind' is a longer token — whole-token semantics must leave
    # it untouched while binding the real ':subject' next to it.
    sql = _connector().apply_access_policy(
        ORDERS,
        _templated_policy("TENANT_ID = :subject AND KIND = :subject_kind"),
        COLUMNS,
        subject="42",
    )
    assert "TENANT_ID = '42'" in sql
    assert ":subject_kind" in sql


def test_filter_with_only_subject_kind_needs_no_subject():
    # A filter whose only ':subject...' token is ':subject_kind' is NOT
    # templated: it must run without a subject and stay verbatim.
    sql = _connector().apply_access_policy(
        ORDERS, _templated_policy("KIND = :subject_kind"), COLUMNS
    )
    assert "WHERE (KIND = :subject_kind)" in sql


def test_governed_denied_namespaces_are_declared_and_refused():
    """The dialect declares its system namespaces for the governed exec
    path's shared refusal. System catalogs are never in the driver's
    object listing, so the governed object scan alone cannot block
    them — a query touching only these would otherwise run unscoped and
    could reveal objects the access policy hides."""
    import pytest as _pytest

    from datalic_db_core import AccessDenied, assert_no_denied_namespaces

    from datalic_snowflake.access_policy import (
        GOVERNED_DENIED_NAMESPACES,
        SnowflakeAccessPolicyMixin,
    )

    assert SnowflakeAccessPolicyMixin.governed_denied_namespaces == GOVERNED_DENIED_NAMESPACES
    assert len(GOVERNED_DENIED_NAMESPACES) > 0
    with _pytest.raises(AccessDenied):
        assert_no_denied_namespaces("SELECT * FROM snowflake.account_usage.tables", GOVERNED_DENIED_NAMESPACES)
