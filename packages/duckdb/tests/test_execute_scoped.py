"""DuckDB execute_scoped — arbitrary reads through policy-scoped CTEs.

Most tests need no live DB: ``execute_scoped`` composes a WITH statement and
hands it to the connector's ``execute``, so they stub ``execute`` and assert
on the composed SQL string (same technique as the execute_query alias test).
The guarantees pinned here:

- every scope becomes a leading CTE named with the object's quoted leaf
  name, so an unqualified reference resolves to the scoped source;
- the scoped SELECT (column mask / row filter) is emitted verbatim inside
  the CTE body — a masked column never appears in the composed statement;
- a query that already opens a WITH gets the scoped CTEs merged in front;
- shapes CTE shadowing cannot cover are refused with ValueError, never
  rewritten: a qualified reference to a scoped object (schema-qualified or
  attached-catalog three-part), a leading WITH RECURSIVE, and two scopes
  collapsing to the same leaf name.

DuckDB runs in-process with zero infra, so one integration-style test at the
bottom runs the whole governed read against a real database file: create,
insert, then prove the masked column is truly absent from the result and the
row filter truly drops the other tenant's rows.
"""

from __future__ import annotations

import asyncio

import pytest

from datalic_db_core import AccessPolicy, ObjectPolicy, ObjectRef, Permission
from datalic_duckdb import DuckDBConnector


ORDERS = ObjectRef(database="analytics", schema="main", name="orders")
COLUMNS = ["id", "customer_id", "email", "ssn", "total"]


def _run(coro):
    return asyncio.new_event_loop().run_until_complete(coro)


class _Recorder(DuckDBConnector):
    """Connector with the DB execution stubbed out; records what would run."""

    def __init__(self) -> None:
        super().__init__({"schema": "main"})
        self.executed: list[tuple[str, int]] = []

    async def execute(self, query, max_rows=1000, **kwargs):  # type: ignore[override]
        self.executed.append((query, max_rows))
        return "SENTINEL"


def _masked_scope(conn: DuckDBConnector) -> str:
    """Real policy composition: deny the ssn column on main.orders."""
    policy = AccessPolicy(
        objects={
            ORDERS: ObjectPolicy(
                permission=Permission.READ,
                deny_columns=frozenset({"ssn"}),
            )
        }
    )
    return conn.apply_access_policy(ORDERS, policy, COLUMNS)


def test_masked_column_scope_routes_through_cte():
    conn = _Recorder()
    scoped = _masked_scope(conn)

    out = _run(conn.execute_scoped("SELECT * FROM orders", {"orders": scoped}))

    assert out == "SENTINEL"
    (sql, max_rows), = conn.executed
    # The scoped SELECT is the CTE body and the original query is intact.
    assert sql == f'WITH "orders" AS ({scoped}) SELECT * FROM orders'
    # The denied column is named nowhere in the composed statement.
    assert "ssn" not in sql
    assert max_rows == 1000


def test_max_rows_is_forwarded():
    conn = _Recorder()
    _run(conn.execute_scoped(
        "SELECT * FROM orders",
        {"orders": 'SELECT "id" FROM "main"."orders"'},
        max_rows=7,
    ))
    (_, max_rows), = conn.executed
    assert max_rows == 7


def test_row_filter_scope_is_inside_the_cte():
    conn = _Recorder()
    scoped = 'SELECT "id", "total" FROM "main"."orders" WHERE (tenant_id = 42)'

    _run(conn.execute_scoped("SELECT SUM(total) FROM orders", {"orders": scoped}))

    (sql, _), = conn.executed
    assert sql.startswith(f'WITH "orders" AS ({scoped})')
    assert sql.endswith("SELECT SUM(total) FROM orders")


def test_multiple_scopes_become_multiple_ctes():
    conn = _Recorder()
    scopes = {
        "orders": 'SELECT "id", "total" FROM "main"."orders"',
        "customers": 'SELECT "id" FROM "main"."customers" WHERE (tenant_id = 42)',
    }

    _run(conn.execute_scoped(
        "SELECT * FROM orders JOIN customers ON customers.id = orders.id",
        scopes,
    ))

    (sql, _), = conn.executed
    assert sql.startswith(
        'WITH "orders" AS (SELECT "id", "total" FROM "main"."orders"), '
        '"customers" AS (SELECT "id" FROM "main"."customers" '
        "WHERE (tenant_id = 42))"
    )
    assert sql.endswith(
        "SELECT * FROM orders JOIN customers ON customers.id = orders.id"
    )


def test_query_with_its_own_with_gets_the_ctes_merged():
    conn = _Recorder()
    query = (
        "WITH recent AS (SELECT * FROM orders WHERE ts > now() - INTERVAL 7 DAY) "
        "SELECT COUNT(*) FROM recent"
    )

    _run(conn.execute_scoped(
        query, {"orders": 'SELECT "id", "ts" FROM "main"."orders"'}
    ))

    (sql, _), = conn.executed
    # One WITH keyword: ours first, the query's own CTE list appended after.
    assert sql == (
        'WITH "orders" AS (SELECT "id", "ts" FROM "main"."orders"), '
        "recent AS (SELECT * FROM orders WHERE ts > now() - INTERVAL 7 DAY) "
        "SELECT COUNT(*) FROM recent"
    )


def test_qualified_reference_to_a_scoped_object_is_refused():
    conn = _Recorder()
    with pytest.raises(ValueError, match="qualified reference"):
        _run(conn.execute_scoped(
            "SELECT * FROM main.orders",
            {"main.orders": 'SELECT "id" FROM "main"."orders"'},
        ))
    assert conn.executed == []


def test_quoted_qualified_reference_is_refused():
    conn = _Recorder()
    with pytest.raises(ValueError, match="qualified reference"):
        _run(conn.execute_scoped(
            'SELECT * FROM "main"."orders"',
            {"main.orders": 'SELECT "id" FROM "main"."orders"'},
        ))
    assert conn.executed == []


def test_qualified_reference_is_refused_even_for_a_bare_scope_key():
    # A scope listed by bare name still cannot be reached through ANY
    # schema qualifier — the qualified form resolves to a base table.
    conn = _Recorder()
    with pytest.raises(ValueError, match="qualified reference"):
        _run(conn.execute_scoped(
            "SELECT * FROM user_data.orders",
            {"orders": 'SELECT "id" FROM "main"."orders"'},
        ))
    assert conn.executed == []


def test_attached_catalog_reference_is_refused():
    # DuckDB can ATTACH other databases; a three-part db.schema.table path
    # reaches the base object just like a schema-qualified one and must be
    # refused the same way (its tail is a <qualifier>.<leaf> token).
    conn = _Recorder()
    with pytest.raises(ValueError, match="qualified reference"):
        _run(conn.execute_scoped(
            "SELECT * FROM warehouse.main.orders",
            {"orders": 'SELECT "id" FROM "main"."orders"'},
        ))
    assert conn.executed == []


def test_with_recursive_query_is_refused():
    conn = _Recorder()
    with pytest.raises(ValueError, match="WITH RECURSIVE"):
        _run(conn.execute_scoped(
            "WITH RECURSIVE t AS (SELECT 1) SELECT * FROM orders",
            {"orders": 'SELECT "id" FROM "main"."orders"'},
        ))
    assert conn.executed == []


def test_qualified_scope_key_shadows_the_unqualified_reference():
    # scan_touched_objects matches the bare leaf, so the scope key arrives
    # qualified while the query references the object unqualified — the
    # CTE must be named with the LEAF so the shadow lands.
    conn = _Recorder()
    _run(conn.execute_scoped(
        "SELECT * FROM orders",
        {"main.orders": 'SELECT "id" FROM "main"."orders"'},
    ))
    (sql, _), = conn.executed
    assert sql == (
        'WITH "orders" AS (SELECT "id" FROM "main"."orders") '
        "SELECT * FROM orders"
    )


def test_quoted_qualified_scope_key_shadows_the_unqualified_reference():
    # list_tables' fully_qualified form carries literal double quotes;
    # the leaf must come out unquoted or the CTE name would double-quote.
    conn = _Recorder()
    _run(conn.execute_scoped(
        "SELECT * FROM orders",
        {'"main"."orders"': 'SELECT "id" FROM "main"."orders"'},
    ))
    (sql, _), = conn.executed
    assert sql.startswith('WITH "orders" AS (')


def test_two_scopes_with_the_same_leaf_name_are_refused():
    conn = _Recorder()
    with pytest.raises(ValueError, match="leaf name"):
        _run(conn.execute_scoped(
            "SELECT * FROM orders",
            {
                "main.orders": 'SELECT "id" FROM "main"."orders"',
                "user_data.orders": 'SELECT "id" FROM "user_data"."orders"',
            },
        ))
    assert conn.executed == []


def test_empty_scopes_runs_the_query_unchanged():
    conn = _Recorder()
    _run(conn.execute_scoped("SELECT * FROM orders", {}, max_rows=5))
    assert conn.executed == [("SELECT * FROM orders", 5)]


def test_subject_bound_scope_lands_inside_the_cte():
    # The governed caller composes scopes with apply_access_policy(...,
    # subject=...) BEFORE calling execute_scoped, so the CTE body must carry
    # the already-bound quoted literal — no placeholder ever reaches the DB.
    conn = _Recorder()
    policy = AccessPolicy(
        objects={
            ORDERS: ObjectPolicy(
                permission=Permission.READ,
                row_filters=("tenant_id = :subject",),
            )
        }
    )
    scoped = conn.apply_access_policy(ORDERS, policy, COLUMNS, subject="42")

    _run(conn.execute_scoped("SELECT SUM(total) FROM orders", {"orders": scoped}))

    (sql, _), = conn.executed
    assert "WHERE (tenant_id = '42')" in sql
    assert ":subject" not in sql
    assert sql.startswith(f'WITH "orders" AS ({scoped})')


def test_non_string_query_is_refused():
    conn = _Recorder()
    with pytest.raises(ValueError, match="SQL query string"):
        _run(conn.execute_scoped(
            [{"$match": {}}],  # a pipeline is not DuckDB input
            {"orders": 'SELECT "id" FROM "main"."orders"'},
        ))
    assert conn.executed == []


# ── Integration: the governed read against a real DuckDB file ──────────


def test_governed_read_masks_and_filters_on_real_data(tmp_path):
    """End-to-end on a real in-process DuckDB: the masked column is truly
    absent from the result set and the row filter truly drops the other
    tenant's rows — not just present in the composed SQL string."""
    import duckdb

    path = str(tmp_path / "governed.duckdb")
    db = duckdb.connect(path)
    try:
        db.execute(
            "CREATE TABLE main.orders "
            "(id INTEGER, tenant_id VARCHAR, ssn VARCHAR, total DOUBLE)"
        )
        db.execute(
            "INSERT INTO main.orders VALUES "
            "(1, 't1', '111-11-1111', 10.0), "
            "(2, 't1', '222-22-2222', 20.0), "
            "(3, 't2', '333-33-3333', 99.0)"
        )
    finally:
        db.close()

    conn = DuckDBConnector({"path": path, "schema": "main"})
    obj = ObjectRef(database=path, schema="main", name="orders")
    policy = AccessPolicy(
        objects={
            obj: ObjectPolicy(
                permission=Permission.READ,
                deny_columns=frozenset({"ssn"}),
                row_filters=("tenant_id = :subject",),
            )
        }
    )
    scoped = conn.apply_access_policy(
        obj, policy, ["id", "tenant_id", "ssn", "total"], subject="t1"
    )

    result = _run(conn.execute_scoped(
        "SELECT * FROM orders ORDER BY id", {"main.orders": scoped}
    ))
    _run(conn.disconnect())

    # Column mask: the denied column never leaves the driver.
    assert result.columns == ["id", "tenant_id", "total"]
    assert all("ssn" not in row for row in result.rows)
    # Row filter: only the bound tenant's rows come back.
    assert [row["id"] for row in result.rows] == [1, 2]
    assert {row["tenant_id"] for row in result.rows} == {"t1"}
