"""Athena SupportsAccessPolicy — native SQL scoped by an AccessPolicy.

No AWS involved: ``apply_access_policy`` is a pure SQL builder, so these
tests assert on the emitted statement. The guarantees pinned here:

- a denied column NEVER appears in the SELECT projection (column mask);
- every policy row filter is AND-ed into the WHERE clause (row filter);
- a denied read raises AccessDenied instead of emitting SQL (fail-closed);
- the FROM is the two-part ``"database"."table"`` form, matching how
  ``list_tables`` qualifies objects (the connection pins the catalog);
- ``execute_scoped`` refuses shapes CTE shadowing cannot cover.
"""

import pytest

from datalic_db_core import (
    AccessDenied,
    AccessPolicy,
    ObjectPolicy,
    ObjectRef,
    Permission,
    QueryResponse,
    SupportsAccessPolicy,
)

from datalic_athena import AthenaConnector


ORDERS = ObjectRef(database=None, schema="sales", name="orders")
COLUMNS = ["id", "customer_id", "email", "ssn", "total"]


def _connector() -> AthenaConnector:
    return AthenaConnector({"database": "sales"})


def test_connector_satisfies_the_protocol():
    assert isinstance(_connector(), SupportsAccessPolicy)


def test_denied_column_never_appears_in_projection():
    policy = AccessPolicy(objects={
        ORDERS: ObjectPolicy(permission=Permission.READ,
                             deny_columns=frozenset({"ssn"})),
    })
    sql = _connector().apply_access_policy(ORDERS, policy, COLUMNS)
    assert "ssn" not in sql
    assert sql == (
        'SELECT "id", "customer_id", "email", "total" '
        'FROM "sales"."orders"'
    )


def test_row_filters_are_anded_into_where():
    policy = AccessPolicy(objects={
        ORDERS: ObjectPolicy(
            permission=Permission.READ,
            row_filters=("region = 'emea'", "total > 0"),
        ),
    })
    sql = _connector().apply_access_policy(ORDERS, policy, COLUMNS)
    assert sql.endswith("WHERE (region = 'emea') AND (total > 0)")


def test_denied_read_raises_instead_of_emitting_sql():
    policy = AccessPolicy()  # deny-by-default
    with pytest.raises(AccessDenied):
        _connector().apply_access_policy(ORDERS, policy, COLUMNS)


def test_subject_binds_as_quoted_literal():
    policy = AccessPolicy(objects={
        ORDERS: ObjectPolicy(
            permission=Permission.READ,
            row_filters=("tenant_id = :subject",),
        ),
    })
    sql = _connector().apply_access_policy(ORDERS, policy, COLUMNS, subject="42")
    assert "(tenant_id = '42')" in sql


def test_templated_filter_without_subject_is_refused():
    policy = AccessPolicy(objects={
        ORDERS: ObjectPolicy(
            permission=Permission.READ,
            row_filters=("tenant_id = :subject",),
        ),
    })
    with pytest.raises(AccessDenied):
        _connector().apply_access_policy(ORDERS, policy, COLUMNS)


# --- execute_scoped ---


def _scoped_connector(captured: list[tuple[str, int]]) -> AthenaConnector:
    c = _connector()

    async def fake_execute(query, max_rows=1000, **kwargs):
        captured.append((query, max_rows))
        return QueryResponse(columns=[], rows=[], row_count=0)

    c.execute = fake_execute
    return c


@pytest.mark.asyncio
async def test_scopes_become_leading_ctes():
    captured: list[tuple[str, int]] = []
    c = _scoped_connector(captured)
    await c.execute_scoped(
        "SELECT customer_id, SUM(total) FROM orders GROUP BY 1",
        {"sales.orders": 'SELECT "id", "total" FROM "sales"."orders"'},
        max_rows=50,
    )
    query, max_rows = captured[0]
    assert query.startswith(
        'WITH "orders" AS (SELECT "id", "total" FROM "sales"."orders") '
    )
    assert max_rows == 50


@pytest.mark.asyncio
async def test_qualified_reference_to_scoped_object_is_refused():
    c = _scoped_connector([])
    with pytest.raises(ValueError, match="qualified reference"):
        await c.execute_scoped(
            "SELECT * FROM sales.orders",
            {"sales.orders": "SELECT 1"},
        )


@pytest.mark.asyncio
async def test_with_recursive_is_refused():
    c = _scoped_connector([])
    with pytest.raises(ValueError, match="WITH RECURSIVE"):
        await c.execute_scoped(
            "WITH RECURSIVE r AS (SELECT 1) SELECT * FROM orders",
            {"orders": "SELECT 1"},
        )


@pytest.mark.asyncio
async def test_colliding_leaf_names_are_refused():
    c = _scoped_connector([])
    with pytest.raises(ValueError, match="share"):
        await c.execute_scoped(
            "SELECT * FROM orders",
            {"sales.orders": "SELECT 1", "archive.orders": "SELECT 2"},
        )


@pytest.mark.asyncio
async def test_no_scopes_delegates_to_plain_execute():
    captured: list[tuple[str, int]] = []
    c = _scoped_connector(captured)
    await c.execute_scoped("SELECT 1", {}, max_rows=7)
    assert captured == [("SELECT 1", 7)]


def test_governed_denied_namespaces_are_declared_and_refused():
    """The dialect declares its system namespaces for the governed exec
    path's shared refusal. System catalogs are never in the driver's
    object listing, so the governed object scan alone cannot block
    them — a query touching only these would otherwise run unscoped and
    could reveal objects the access policy hides."""
    import pytest as _pytest

    from datalic_db_core import AccessDenied, assert_no_denied_namespaces

    from datalic_athena.access_policy import (
        GOVERNED_DENIED_NAMESPACES,
        AthenaAccessPolicyMixin,
    )

    assert AthenaAccessPolicyMixin.governed_denied_namespaces == GOVERNED_DENIED_NAMESPACES
    assert len(GOVERNED_DENIED_NAMESPACES) > 0
    with _pytest.raises(AccessDenied):
        assert_no_denied_namespaces("SELECT * FROM information_schema.tables", GOVERNED_DENIED_NAMESPACES)
