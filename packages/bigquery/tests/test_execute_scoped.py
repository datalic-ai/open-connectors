"""BigQuery execute_scoped — arbitrary reads through policy-scoped CTEs.

No live warehouse: ``execute_scoped`` composes a WITH statement and hands it
to the connector's ``execute``, so these tests stub ``execute`` and assert on
the composed SQL string (same technique as the execute_query alias test). The
guarantees pinned here:

- every scope becomes a leading CTE named with the object's backtick-quoted
  leaf name, so an unqualified reference resolves to the scoped source;
- the scoped SELECT (column mask / row filter) is emitted verbatim inside
  the CTE body — a masked column never appears in the composed statement;
- a query that already opens a WITH gets the scoped CTEs merged in front;
- shapes CTE shadowing cannot cover are refused with ValueError, never
  rewritten: a qualified reference to a scoped object (two-part,
  three-part, per-part backticked, or the backtick-quoted whole-path
  token), a leading WITH RECURSIVE, and two scopes collapsing to the
  same leaf name.
"""

from __future__ import annotations

import asyncio

import pytest

from datalic_db_core import AccessPolicy, ObjectPolicy, ObjectRef, Permission
from datalic_bigquery.connector import BigQueryConnector


ORDERS = ObjectRef(database="my-project", schema="sales", name="orders")
COLUMNS = ["id", "customer_id", "email", "ssn", "total"]


def _run(coro):
    return asyncio.run(coro)


class _Recorder(BigQueryConnector):
    """Connector with the warehouse execution stubbed out; records what would run."""

    def __init__(self) -> None:
        super().__init__({"project": "my-project", "dataset": "sales"})
        self.executed: list[tuple[str, int]] = []

    async def execute(self, query, max_rows=1000, **kwargs):  # type: ignore[override]
        self.executed.append((query, max_rows))
        return "SENTINEL"


def _masked_scope(conn: BigQueryConnector) -> str:
    """Real policy composition: deny the ssn column on sales.orders."""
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
    assert sql == f"WITH `orders` AS ({scoped}) SELECT * FROM orders"
    # The denied column is named nowhere in the composed statement.
    assert "ssn" not in sql
    assert max_rows == 1000


def test_max_rows_is_forwarded():
    conn = _Recorder()
    _run(conn.execute_scoped(
        "SELECT * FROM orders",
        {"orders": "SELECT `id` FROM `sales.orders`"},
        max_rows=7,
    ))
    (_, max_rows), = conn.executed
    assert max_rows == 7


def test_row_filter_scope_is_inside_the_cte():
    conn = _Recorder()
    scoped = "SELECT `id`, `total` FROM `sales.orders` WHERE (tenant_id = 42)"

    _run(conn.execute_scoped("SELECT SUM(total) FROM orders", {"orders": scoped}))

    (sql, _), = conn.executed
    assert sql.startswith(f"WITH `orders` AS ({scoped})")
    assert sql.endswith("SELECT SUM(total) FROM orders")


def test_multiple_scopes_become_multiple_ctes():
    conn = _Recorder()
    scopes = {
        "orders": "SELECT `id`, `total` FROM `sales.orders`",
        "customers": "SELECT `id` FROM `sales.customers` WHERE (tenant_id = 42)",
    }

    _run(conn.execute_scoped(
        "SELECT * FROM orders JOIN customers ON customers.id = orders.id",
        scopes,
    ))

    (sql, _), = conn.executed
    assert sql.startswith(
        "WITH `orders` AS (SELECT `id`, `total` FROM `sales.orders`), "
        "`customers` AS (SELECT `id` FROM `sales.customers` "
        "WHERE (tenant_id = 42))"
    )
    assert sql.endswith(
        "SELECT * FROM orders JOIN customers ON customers.id = orders.id"
    )


def test_query_with_its_own_with_gets_the_ctes_merged():
    conn = _Recorder()
    query = (
        "WITH recent AS (SELECT * FROM orders "
        "WHERE ts > TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 7 DAY)) "
        "SELECT COUNT(*) FROM recent"
    )

    _run(conn.execute_scoped(
        query, {"orders": "SELECT `id`, `ts` FROM `sales.orders`"}
    ))

    (sql, _), = conn.executed
    # One WITH keyword: ours first, the query's own CTE list appended after.
    assert sql == (
        "WITH `orders` AS (SELECT `id`, `ts` FROM `sales.orders`), "
        "recent AS (SELECT * FROM orders "
        "WHERE ts > TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 7 DAY)) "
        "SELECT COUNT(*) FROM recent"
    )


def test_two_part_qualified_reference_is_refused():
    conn = _Recorder()
    with pytest.raises(ValueError, match="qualified reference"):
        _run(conn.execute_scoped(
            "SELECT * FROM sales.orders",
            {"sales.orders": "SELECT `id` FROM `sales.orders`"},
        ))
    assert conn.executed == []


def test_three_part_qualified_reference_is_refused():
    # project.dataset.table — the dataset.table tail is itself a qualified
    # reference to the scoped leaf, so the refusal must fire.
    conn = _Recorder()
    with pytest.raises(ValueError, match="qualified reference"):
        _run(conn.execute_scoped(
            "SELECT * FROM proj.sales.orders",
            {"sales.orders": "SELECT `id` FROM `sales.orders`"},
        ))
    assert conn.executed == []


def test_backtick_whole_path_qualified_reference_is_refused():
    # BigQuery quotes a full path as ONE token: `proj.sales.orders` contains
    # dots inside a single backtick pair — per-part scanning can't see it,
    # so the whole-path form must be refused explicitly.
    conn = _Recorder()
    with pytest.raises(ValueError, match="qualified reference"):
        _run(conn.execute_scoped(
            "SELECT * FROM `proj.sales.orders`",
            {"sales.orders": "SELECT `id` FROM `sales.orders`"},
        ))
    assert conn.executed == []


def test_backtick_two_part_whole_path_reference_is_refused():
    conn = _Recorder()
    with pytest.raises(ValueError, match="qualified reference"):
        _run(conn.execute_scoped(
            "SELECT * FROM `sales.orders`",
            {"sales.orders": "SELECT `id` FROM `sales.orders`"},
        ))
    assert conn.executed == []


def test_per_part_backticked_qualified_reference_is_refused():
    conn = _Recorder()
    with pytest.raises(ValueError, match="qualified reference"):
        _run(conn.execute_scoped(
            "SELECT * FROM `sales`.`orders`",
            {"sales.orders": "SELECT `id` FROM `sales.orders`"},
        ))
    assert conn.executed == []


def test_dashed_project_qualified_reference_is_refused():
    # GCP project ids may carry dashes (my-project.sales.orders); the
    # dataset.table tail must still be caught by the qualified scan.
    conn = _Recorder()
    with pytest.raises(ValueError, match="qualified reference"):
        _run(conn.execute_scoped(
            "SELECT * FROM `my-project.sales.orders`",
            {"orders": "SELECT `id` FROM `sales.orders`"},
        ))
    assert conn.executed == []


def test_qualified_reference_is_refused_even_for_a_bare_scope_key():
    # A scope listed by bare name still cannot be reached through ANY
    # dataset qualifier — the qualified form resolves to a base table.
    conn = _Recorder()
    with pytest.raises(ValueError, match="qualified reference"):
        _run(conn.execute_scoped(
            "SELECT * FROM staging.orders",
            {"orders": "SELECT `id` FROM `sales.orders`"},
        ))
    assert conn.executed == []


def test_with_recursive_query_is_refused():
    conn = _Recorder()
    with pytest.raises(ValueError, match="WITH RECURSIVE"):
        _run(conn.execute_scoped(
            "WITH RECURSIVE t AS (SELECT 1) SELECT * FROM orders",
            {"orders": "SELECT `id` FROM `sales.orders`"},
        ))
    assert conn.executed == []


def test_qualified_scope_key_shadows_the_unqualified_reference():
    # scan_touched_objects matches the bare leaf, so the scope key arrives
    # qualified while the query references the object unqualified — the
    # CTE must be named with the LEAF so the shadow lands.
    conn = _Recorder()
    _run(conn.execute_scoped(
        "SELECT * FROM orders",
        {"sales.orders": "SELECT `id` FROM `sales.orders`"},
    ))
    (sql, _), = conn.executed
    assert sql == (
        "WITH `orders` AS (SELECT `id` FROM `sales.orders`) "
        "SELECT * FROM orders"
    )


def test_backtick_whole_path_scope_key_shadows_the_unqualified_reference():
    # list_tables' fully_qualified form is `project.dataset.table` — one
    # backtick pair around the whole dotted path. The leaf must come out
    # bare ("orders") or the CTE name would carry stray backticks/dots.
    conn = _Recorder()
    _run(conn.execute_scoped(
        "SELECT * FROM orders",
        {"`my-project.sales.orders`": "SELECT `id` FROM `sales.orders`"},
    ))
    (sql, _), = conn.executed
    assert sql.startswith("WITH `orders` AS (")


def test_two_scopes_with_the_same_leaf_name_are_refused():
    conn = _Recorder()
    with pytest.raises(ValueError, match="leaf name"):
        _run(conn.execute_scoped(
            "SELECT * FROM orders",
            {
                "sales.orders": "SELECT `id` FROM `sales.orders`",
                "staging.orders": "SELECT `id` FROM `staging.orders`",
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
    assert sql.startswith(f"WITH `orders` AS ({scoped})")


def test_scoped_cte_body_matches_the_drivers_own_read_qualification():
    # The dataset rides in ObjectRef.schema; the scope's FROM must use the
    # identical whole-path backtick token the driver's own reads compose
    # (sample/read_rows emit FROM `dataset.table`), so the scoped read hits
    # the same object the unscoped read would.
    conn = _Recorder()
    scoped = _masked_scope(conn)
    assert "FROM `sales.orders`" in scoped

    _run(conn.execute_scoped("SELECT COUNT(*) FROM orders", {"orders": scoped}))

    (sql, _), = conn.executed
    assert "FROM `sales.orders`" in sql


def test_non_string_query_is_refused():
    conn = _Recorder()
    with pytest.raises(ValueError, match="SQL query string"):
        _run(conn.execute_scoped(
            [{"$match": {}}],  # a pipeline is not BigQuery input
            {"orders": "SELECT `id` FROM `sales.orders`"},
        ))
    assert conn.executed == []
