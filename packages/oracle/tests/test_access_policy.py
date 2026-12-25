"""Oracle SupportsAccessPolicy — native SQL scoped by an AccessPolicy.

No live DB: ``apply_access_policy`` is a pure SQL builder, so these tests assert
on the emitted statement. The guarantees the driver must uphold are pinned
directly against the SQL string:

- a denied column NEVER appears in the SELECT projection (column mask);
- every policy row filter is AND-ed into the WHERE clause (row filter);
- a denied read raises AccessDenied instead of emitting SQL (fail-closed);
- no residual ``:subject`` token survives into the emitted SQL — Oracle's
  native bind syntax is ``:name``, so a leftover placeholder would reach
  oracledb as an unbound bind variable.

Identifiers use the upper-case, case-as-stored form Oracle's data dictionary
returns (the same form ``list_tables`` emits), quoted case-exact.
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
from datalic_oracle.connector import OracleConnector


ORDERS = ObjectRef(database="XEPDB1", schema="SCOTT", name="ORDERS")
COLUMNS = ["ID", "CUSTOMER_ID", "EMAIL", "SSN", "TOTAL"]


def _connector() -> OracleConnector:
    return OracleConnector({"username": "SCOTT"})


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
        'SELECT "ID", "CUSTOMER_ID", "EMAIL", "TOTAL" FROM "SCOTT"."ORDERS"'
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
    assert sql == 'SELECT "ID", "TOTAL" FROM "SCOTT"."ORDERS"'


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
                row_filters=("TENANT_ID = 42", "REGION = 'EU' OR REGION = 'UK'"),
            )
        }
    )
    sql = _connector().apply_access_policy(ORDERS, policy, COLUMNS)
    # Each filter parenthesized so an inner OR can't widen the conjunction.
    assert "WHERE (TENANT_ID = 42) AND (REGION = 'EU' OR REGION = 'UK')" in sql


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
    obj = ObjectRef(database="XEPDB1", name="ORDERS")  # no schema
    policy = AccessPolicy(objects={obj: ObjectPolicy(permission=Permission.READ)})
    sql = _connector().apply_access_policy(obj, policy, ["ID"])
    # The connection default is the connected user, upper-cased.
    assert 'FROM "SCOTT"."ORDERS"' in sql


def test_identifiers_are_quoted_case_exact():
    # The ObjectRef carries the case-as-stored names the data dictionary
    # returns; the composer quotes them verbatim — no folding — so the
    # scoped SELECT matches list_tables' "SCHEMA"."TABLE" form.
    obj = ObjectRef(database="XEPDB1", schema="Scott", name="MixedCase")
    policy = AccessPolicy(objects={obj: ObjectPolicy(permission=Permission.READ)})
    sql = _connector().apply_access_policy(obj, policy, ["Id"])
    assert sql == 'SELECT "Id" FROM "Scott"."MixedCase"'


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


def test_no_residual_subject_bind_token_ever_reaches_the_driver():
    # Oracle's native bind-parameter syntax is :name — a leftover :subject
    # in the SQL would be treated by oracledb as an UNBOUND BIND VARIABLE
    # (ORA-01008) rather than inert text. Pin that the whole-token
    # replacement leaves no residue anywhere in the statement, even when
    # the placeholder appears many times across many filters.
    sql = _connector().apply_access_policy(
        ORDERS,
        _templated_policy(
            ":subject = TENANT_ID",
            "OWNER_ID = :subject OR :subject = CREATED_BY",
            "REGION IN ('EU', 'UK')",
        ),
        COLUMNS,
        subject="tenant-7",
    )
    assert ":subject" not in sql
    assert sql.count("'tenant-7'") == 3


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
                row_filters=("TENANT_ID = 42", "REGION = 'EU' OR REGION = 'UK'"),
            )
        }
    )
    with_subject = _connector().apply_access_policy(
        ORDERS, policy, COLUMNS, subject="7"
    )
    without_subject = _connector().apply_access_policy(ORDERS, policy, COLUMNS)
    assert with_subject == without_subject
    assert "WHERE (TENANT_ID = 42) AND (REGION = 'EU' OR REGION = 'UK')" in with_subject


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

    from datalic_oracle.access_policy import (
        GOVERNED_DENIED_NAMESPACES,
        OracleAccessPolicyMixin,
    )

    assert OracleAccessPolicyMixin.governed_denied_namespaces == GOVERNED_DENIED_NAMESPACES
    assert len(GOVERNED_DENIED_NAMESPACES) > 0
    with _pytest.raises(AccessDenied):
        assert_no_denied_namespaces("SELECT * FROM all_tables", GOVERNED_DENIED_NAMESPACES)
