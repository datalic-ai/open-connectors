"""SQL Server execute_scoped — arbitrary reads through policy-scoped CTEs.

No live DB: ``execute_scoped`` composes a WITH statement and hands it to the
connector's ``execute``, so these tests stub ``execute`` and assert on the
composed SQL string (same technique as the execute_query alias test). The
guarantees pinned here:

- every scope becomes a leading CTE named with the object's bracket-quoted
  leaf name, so an unqualified reference resolves to the scoped source;
- the scoped SELECT (column mask / row filter) is emitted verbatim inside
  the CTE body — a masked column never appears in the composed statement;
- a query that already opens a WITH gets the scoped CTEs merged in front
  (one WITH keyword — T-SQL allows a single CTE list per statement);
- shapes CTE shadowing cannot cover are refused with ValueError, never
  rewritten: a qualified reference to a scoped object (plain or
  bracketed), a query starting with a semicolon (';WITH' batch prefix),
  a recursive CTE (a body that mentions its own name — T-SQL spells
  recursion that way, without a keyword), an unparseable leading WITH,
  and two scopes collapsing to the same leaf name.
"""

from __future__ import annotations

import asyncio

import pytest

from datalic_db_core import AccessPolicy, ObjectPolicy, ObjectRef, Permission
from datalic_sqlserver.connector import SQLServerConnector


ORDERS = ObjectRef(database="analytics", schema="dbo", name="orders")
COLUMNS = ["id", "customer_id", "email", "ssn", "total"]


def _run(coro):
    return asyncio.run(coro)


class _Recorder(SQLServerConnector):
    """Connector with the DB execution stubbed out; records what would run."""

    def __init__(self) -> None:
        super().__init__({"schema": "dbo"})
        self.executed: list[tuple[str, int]] = []

    async def execute(self, query, max_rows=1000, **kwargs):  # type: ignore[override]
        self.executed.append((query, max_rows))
        return "SENTINEL"


def _masked_scope(conn: SQLServerConnector) -> str:
    """Real policy composition: deny the ssn column on dbo.orders."""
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
    assert sql == f"WITH [orders] AS ({scoped}) SELECT * FROM orders"
    # The denied column is named nowhere in the composed statement.
    assert "ssn" not in sql
    assert max_rows == 1000


def test_max_rows_is_forwarded():
    conn = _Recorder()
    _run(conn.execute_scoped(
        "SELECT * FROM orders",
        {"orders": "SELECT [id] FROM [dbo].[orders]"},
        max_rows=7,
    ))
    (_, max_rows), = conn.executed
    assert max_rows == 7


def test_row_filter_scope_is_inside_the_cte():
    conn = _Recorder()
    scoped = "SELECT [id], [total] FROM [dbo].[orders] WHERE (tenant_id = 42)"

    _run(conn.execute_scoped("SELECT SUM(total) FROM orders", {"orders": scoped}))

    (sql, _), = conn.executed
    assert sql.startswith(f"WITH [orders] AS ({scoped})")
    assert sql.endswith("SELECT SUM(total) FROM orders")


def test_multiple_scopes_become_multiple_ctes():
    conn = _Recorder()
    scopes = {
        "orders": "SELECT [id], [total] FROM [dbo].[orders]",
        "customers": "SELECT [id] FROM [dbo].[customers] WHERE (tenant_id = 42)",
    }

    _run(conn.execute_scoped(
        "SELECT * FROM orders JOIN customers ON customers.id = orders.id",
        scopes,
    ))

    (sql, _), = conn.executed
    assert sql.startswith(
        "WITH [orders] AS (SELECT [id], [total] FROM [dbo].[orders]), "
        "[customers] AS (SELECT [id] FROM [dbo].[customers] "
        "WHERE (tenant_id = 42))"
    )
    assert sql.endswith(
        "SELECT * FROM orders JOIN customers ON customers.id = orders.id"
    )


def test_query_with_its_own_with_gets_the_ctes_merged():
    conn = _Recorder()
    query = (
        "WITH recent AS (SELECT * FROM orders WHERE ts > DATEADD(day, -7, GETDATE())) "
        "SELECT COUNT(*) FROM recent"
    )

    _run(conn.execute_scoped(
        query, {"orders": "SELECT [id], [ts] FROM [dbo].[orders]"}
    ))

    (sql, _), = conn.executed
    # One WITH keyword: ours first, the query's own CTE list appended after.
    assert sql == (
        "WITH [orders] AS (SELECT [id], [ts] FROM [dbo].[orders]), "
        "recent AS (SELECT * FROM orders WHERE ts > DATEADD(day, -7, GETDATE())) "
        "SELECT COUNT(*) FROM recent"
    )


def test_chained_ctes_referencing_earlier_ctes_are_allowed():
    # A CTE that references a PREVIOUS CTE is plain chaining, not
    # recursion — only a body that mentions its OWN name refuses.
    conn = _Recorder()
    query = (
        "WITH a AS (SELECT id FROM orders), b AS (SELECT id FROM a) "
        "SELECT COUNT(*) FROM b"
    )
    _run(conn.execute_scoped(
        query, {"orders": "SELECT [id] FROM [dbo].[orders]"}
    ))
    (sql, _), = conn.executed
    assert sql.startswith("WITH [orders] AS (SELECT [id] FROM [dbo].[orders]), a AS")


def test_qualified_reference_to_a_scoped_object_is_refused():
    conn = _Recorder()
    with pytest.raises(ValueError, match="qualified reference"):
        _run(conn.execute_scoped(
            "SELECT * FROM dbo.orders",
            {"dbo.orders": "SELECT [id] FROM [dbo].[orders]"},
        ))
    assert conn.executed == []


def test_bracketed_qualified_reference_is_refused():
    conn = _Recorder()
    with pytest.raises(ValueError, match="qualified reference"):
        _run(conn.execute_scoped(
            "SELECT * FROM [dbo].[orders]",
            {"dbo.orders": "SELECT [id] FROM [dbo].[orders]"},
        ))
    assert conn.executed == []


def test_qualified_reference_is_refused_even_for_a_bare_scope_key():
    # A scope listed by bare name still cannot be reached through ANY
    # schema qualifier — the qualified form resolves to a base table.
    conn = _Recorder()
    with pytest.raises(ValueError, match="qualified reference"):
        _run(conn.execute_scoped(
            "SELECT * FROM staging.orders",
            {"orders": "SELECT [id] FROM [dbo].[orders]"},
        ))
    assert conn.executed == []


def test_database_qualified_empty_schema_reference_is_refused():
    # T-SQL's db..table form (empty schema part) also resolves to a base
    # table and must refuse the same way.
    conn = _Recorder()
    with pytest.raises(ValueError, match="qualified reference"):
        _run(conn.execute_scoped(
            "SELECT * FROM analytics..orders",
            {"orders": "SELECT [id] FROM [dbo].[orders]"},
        ))
    assert conn.executed == []


def test_leading_semicolon_batch_prefix_is_refused():
    conn = _Recorder()
    with pytest.raises(ValueError, match="semicolon"):
        _run(conn.execute_scoped(
            ";WITH recent AS (SELECT id FROM orders) SELECT * FROM recent",
            {"orders": "SELECT [id] FROM [dbo].[orders]"},
        ))
    assert conn.executed == []


def test_recursive_cte_is_refused():
    # T-SQL spells recursion as a self-reference inside the CTE body — no
    # RECURSIVE keyword exists to key off, so the body scan must catch it.
    conn = _Recorder()
    query = (
        "WITH walk AS (SELECT id, parent_id FROM orders WHERE parent_id IS NULL "
        "UNION ALL SELECT o.id, o.parent_id FROM orders o JOIN walk w "
        "ON o.parent_id = w.id) SELECT * FROM walk"
    )
    with pytest.raises(ValueError, match="recursive"):
        _run(conn.execute_scoped(
            query, {"orders": "SELECT [id], [parent_id] FROM [dbo].[orders]"}
        ))
    assert conn.executed == []


def test_bracketed_self_reference_is_still_refused():
    conn = _Recorder()
    query = (
        "WITH walk AS (SELECT id FROM orders UNION ALL "
        "SELECT id FROM [walk]) SELECT * FROM walk"
    )
    with pytest.raises(ValueError, match="recursive"):
        _run(conn.execute_scoped(
            query, {"orders": "SELECT [id] FROM [dbo].[orders]"}
        ))
    assert conn.executed == []


def test_unparseable_leading_with_is_refused():
    # A leading WITH that does not scan as a plain CTE list refuses rather
    # than risking a merge that reads a base table unscoped (fail closed).
    conn = _Recorder()
    with pytest.raises(ValueError, match="did not scan"):
        _run(conn.execute_scoped(
            "WITH recent (SELECT * FROM orders",  # missing AS, unbalanced
            {"orders": "SELECT [id] FROM [dbo].[orders]"},
        ))
    assert conn.executed == []


def test_qualified_scope_key_shadows_the_unqualified_reference():
    # scan_touched_objects matches the bare leaf, so the scope key arrives
    # qualified while the query references the object unqualified — the
    # CTE must be named with the LEAF so the shadow lands.
    conn = _Recorder()
    _run(conn.execute_scoped(
        "SELECT * FROM orders",
        {"dbo.orders": "SELECT [id] FROM [dbo].[orders]"},
    ))
    (sql, _), = conn.executed
    assert sql == (
        "WITH [orders] AS (SELECT [id] FROM [dbo].[orders]) "
        "SELECT * FROM orders"
    )


def test_bracketed_qualified_scope_key_shadows_the_unqualified_reference():
    # list_tables' fully_qualified form carries literal brackets; the leaf
    # must come out unbracketed or the CTE name would double-bracket.
    conn = _Recorder()
    _run(conn.execute_scoped(
        "SELECT * FROM orders",
        {"[dbo].[orders]": "SELECT [id] FROM [dbo].[orders]"},
    ))
    (sql, _), = conn.executed
    assert sql.startswith("WITH [orders] AS (")


def test_two_scopes_with_the_same_leaf_name_are_refused():
    conn = _Recorder()
    with pytest.raises(ValueError, match="leaf name"):
        _run(conn.execute_scoped(
            "SELECT * FROM orders",
            {
                "dbo.orders": "SELECT [id] FROM [dbo].[orders]",
                "staging.orders": "SELECT [id] FROM [staging].[orders]",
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
    assert sql.startswith(f"WITH [orders] AS ({scoped})")


def test_non_string_query_is_refused():
    conn = _Recorder()
    with pytest.raises(ValueError, match="SQL query string"):
        _run(conn.execute_scoped(
            [{"$match": {}}],  # a pipeline is not SQL Server input
            {"orders": "SELECT [id] FROM [dbo].[orders]"},
        ))
    assert conn.executed == []
