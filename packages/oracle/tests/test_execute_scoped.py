"""Oracle execute_scoped — arbitrary reads through policy-scoped CTEs.

No live DB: ``execute_scoped`` composes a WITH statement (subquery factoring)
and hands it to the connector's ``execute``, so these tests stub ``execute``
and assert on the composed SQL string (same technique as the execute_query
alias test). The guarantees pinned here:

- every scope becomes a leading CTE named with the object's quoted leaf
  name, so an unqualified reference resolves to the scoped source;
- the scoped SELECT (column mask / row filter) is emitted verbatim inside
  the CTE body — a masked column never appears in the composed statement;
- a query that already opens a WITH gets the scoped CTEs merged in front;
- shapes CTE shadowing cannot cover are refused with ValueError, never
  rewritten: a qualified reference to a scoped object (case-insensitive,
  plain or quoted), a recursive query (Oracle spells recursion as a plain
  WITH whose CTE references its own name — no RECURSIVE keyword), and two
  scopes collapsing to the same leaf name.
"""

from __future__ import annotations

import asyncio

import pytest

from datalic_db_core import AccessPolicy, ObjectPolicy, ObjectRef, Permission
from datalic_oracle.connector import OracleConnector


ORDERS = ObjectRef(database="XEPDB1", schema="SCOTT", name="ORDERS")
COLUMNS = ["ID", "CUSTOMER_ID", "EMAIL", "SSN", "TOTAL"]


def _run(coro):
    return asyncio.run(coro)


class _Recorder(OracleConnector):
    """Connector with the DB execution stubbed out; records what would run."""

    def __init__(self) -> None:
        super().__init__({"username": "SCOTT"})
        self.executed: list[tuple[str, int]] = []

    async def execute(self, query, max_rows=1000, **kwargs):  # type: ignore[override]
        self.executed.append((query, max_rows))
        return "SENTINEL"


def _masked_scope(conn: OracleConnector) -> str:
    """Real policy composition: deny the SSN column on SCOTT.ORDERS."""
    policy = AccessPolicy(
        objects={
            ORDERS: ObjectPolicy(
                permission=Permission.READ,
                deny_columns=frozenset({"SSN"}),
            )
        }
    )
    return conn.apply_access_policy(ORDERS, policy, COLUMNS)


def test_masked_column_scope_routes_through_cte():
    conn = _Recorder()
    scoped = _masked_scope(conn)

    out = _run(conn.execute_scoped("SELECT * FROM ORDERS", {"ORDERS": scoped}))

    assert out == "SENTINEL"
    (sql, max_rows), = conn.executed
    # The scoped SELECT is the CTE body and the original query is intact.
    assert sql == f'WITH "ORDERS" AS ({scoped}) SELECT * FROM ORDERS'
    # The denied column is named nowhere in the composed statement.
    assert "SSN" not in sql
    assert max_rows == 1000


def test_max_rows_is_forwarded():
    conn = _Recorder()
    _run(conn.execute_scoped(
        "SELECT * FROM ORDERS",
        {"ORDERS": 'SELECT "ID" FROM "SCOTT"."ORDERS"'},
        max_rows=7,
    ))
    (_, max_rows), = conn.executed
    assert max_rows == 7


def test_row_filter_scope_is_inside_the_cte():
    conn = _Recorder()
    scoped = 'SELECT "ID", "TOTAL" FROM "SCOTT"."ORDERS" WHERE (TENANT_ID = 42)'

    _run(conn.execute_scoped("SELECT SUM(TOTAL) FROM ORDERS", {"ORDERS": scoped}))

    (sql, _), = conn.executed
    assert sql.startswith(f'WITH "ORDERS" AS ({scoped})')
    assert sql.endswith("SELECT SUM(TOTAL) FROM ORDERS")


def test_multiple_scopes_become_multiple_ctes():
    conn = _Recorder()
    scopes = {
        "ORDERS": 'SELECT "ID", "TOTAL" FROM "SCOTT"."ORDERS"',
        "CUSTOMERS": 'SELECT "ID" FROM "SCOTT"."CUSTOMERS" WHERE (TENANT_ID = 42)',
    }

    _run(conn.execute_scoped(
        "SELECT * FROM ORDERS JOIN CUSTOMERS ON CUSTOMERS.ID = ORDERS.ID",
        scopes,
    ))

    (sql, _), = conn.executed
    assert sql.startswith(
        'WITH "ORDERS" AS (SELECT "ID", "TOTAL" FROM "SCOTT"."ORDERS"), '
        '"CUSTOMERS" AS (SELECT "ID" FROM "SCOTT"."CUSTOMERS" '
        "WHERE (TENANT_ID = 42))"
    )
    assert sql.endswith(
        "SELECT * FROM ORDERS JOIN CUSTOMERS ON CUSTOMERS.ID = ORDERS.ID"
    )


def test_query_with_its_own_with_gets_the_ctes_merged():
    conn = _Recorder()
    query = (
        "WITH RECENT AS (SELECT * FROM ORDERS WHERE TS > SYSDATE - 7) "
        "SELECT COUNT(*) FROM RECENT"
    )

    _run(conn.execute_scoped(
        query, {"ORDERS": 'SELECT "ID", "TS" FROM "SCOTT"."ORDERS"'}
    ))

    (sql, _), = conn.executed
    # One WITH keyword: ours first, the query's own CTE list appended after.
    assert sql == (
        'WITH "ORDERS" AS (SELECT "ID", "TS" FROM "SCOTT"."ORDERS"), '
        "RECENT AS (SELECT * FROM ORDERS WHERE TS > SYSDATE - 7) "
        "SELECT COUNT(*) FROM RECENT"
    )


def test_qualified_reference_to_a_scoped_object_is_refused():
    conn = _Recorder()
    with pytest.raises(ValueError, match="qualified reference"):
        _run(conn.execute_scoped(
            "SELECT * FROM SCOTT.ORDERS",
            {"SCOTT.ORDERS": 'SELECT "ID" FROM "SCOTT"."ORDERS"'},
        ))
    assert conn.executed == []


def test_quoted_qualified_reference_is_refused():
    conn = _Recorder()
    with pytest.raises(ValueError, match="qualified reference"):
        _run(conn.execute_scoped(
            'SELECT * FROM "SCOTT"."ORDERS"',
            {"SCOTT.ORDERS": 'SELECT "ID" FROM "SCOTT"."ORDERS"'},
        ))
    assert conn.executed == []


def test_qualified_reference_is_refused_case_insensitively():
    # Oracle folds unquoted identifiers to upper case, so scott.orders,
    # SCOTT.ORDERS and Scott.Orders all resolve to the same base table —
    # every casing must refuse, plain or quoted, whatever case the scope
    # key itself uses.
    for spelling in (
        "SELECT * FROM scott.orders",
        "SELECT * FROM Scott.Orders",
        'SELECT * FROM scott."ORDERS"',
        'SELECT * FROM "SCOTT".orders',
    ):
        conn = _Recorder()
        with pytest.raises(ValueError, match="qualified reference"):
            _run(conn.execute_scoped(
                spelling,
                {'"SCOTT"."ORDERS"': 'SELECT "ID" FROM "SCOTT"."ORDERS"'},
            ))
        assert conn.executed == []


def test_qualified_reference_is_refused_even_for_a_bare_scope_key():
    # A scope listed by bare name still cannot be reached through ANY
    # schema qualifier — the qualified form resolves to a base table.
    conn = _Recorder()
    with pytest.raises(ValueError, match="qualified reference"):
        _run(conn.execute_scoped(
            "SELECT * FROM STAGING.ORDERS",
            {"ORDERS": 'SELECT "ID" FROM "SCOTT"."ORDERS"'},
        ))
    assert conn.executed == []


def test_with_recursive_spelling_is_refused():
    # Oracle has no RECURSIVE keyword — this spelling is either invalid
    # Oracle SQL or recursive intent; refuse before composing.
    conn = _Recorder()
    with pytest.raises(ValueError, match="WITH RECURSIVE"):
        _run(conn.execute_scoped(
            "WITH RECURSIVE T AS (SELECT 1 FROM DUAL) SELECT * FROM ORDERS",
            {"ORDERS": 'SELECT "ID" FROM "SCOTT"."ORDERS"'},
        ))
    assert conn.executed == []


def test_self_referencing_cte_is_refused():
    # Oracle spells recursion as a PLAIN WITH whose CTE body references its
    # own name. Merging our scoped CTE list in front of it composes invalid
    # SQL, so the shape must refuse — the RECURSIVE-keyword check alone
    # would wave it through.
    conn = _Recorder()
    query = (
        "WITH T AS (SELECT 1 AS N FROM DUAL UNION ALL SELECT N + 1 FROM T) "
        "SELECT * FROM T, ORDERS"
    )
    with pytest.raises(ValueError, match="references its own name"):
        _run(conn.execute_scoped(
            query, {"ORDERS": 'SELECT "ID" FROM "SCOTT"."ORDERS"'}
        ))
    assert conn.executed == []


def test_self_referencing_quoted_cte_is_refused():
    # The self-reference scan must see through quoting: an unquoted T and a
    # quoted "T" are the same identifier once Oracle folds case.
    conn = _Recorder()
    query = (
        'WITH T AS (SELECT 1 AS N FROM DUAL UNION ALL SELECT N + 1 FROM "T") '
        "SELECT * FROM T, ORDERS"
    )
    with pytest.raises(ValueError, match="references its own name"):
        _run(conn.execute_scoped(
            query, {"ORDERS": 'SELECT "ID" FROM "SCOTT"."ORDERS"'}
        ))
    assert conn.executed == []


def test_search_clause_is_refused():
    # SEARCH DEPTH/BREADTH FIRST BY is only valid on a recursive CTE —
    # its presence marks recursion even before the self-reference scan.
    conn = _Recorder()
    query = (
        "WITH T (N) AS (SELECT 1 FROM DUAL) "
        "SEARCH DEPTH FIRST BY N SET ORD "
        "SELECT * FROM T, ORDERS"
    )
    with pytest.raises(ValueError, match="SEARCH/CYCLE"):
        _run(conn.execute_scoped(
            query, {"ORDERS": 'SELECT "ID" FROM "SCOTT"."ORDERS"'}
        ))
    assert conn.executed == []


def test_unparseable_leading_with_is_refused():
    # Conservative fail-closed: a leading WITH whose CTE list doesn't parse
    # as 'name AS (...)' entries can hide recursion — refuse rather than
    # guess.
    conn = _Recorder()
    with pytest.raises(ValueError, match="cannot be ruled out"):
        _run(conn.execute_scoped(
            "WITH FUNCTION F RETURN NUMBER IS BEGIN RETURN 1; END; "
            "SELECT F FROM ORDERS",
            {"ORDERS": 'SELECT "ID" FROM "SCOTT"."ORDERS"'},
        ))
    assert conn.executed == []


def test_non_recursive_cte_body_with_string_parens_still_merges():
    # The body scanner is quote-aware: parens and quotes inside a string
    # literal must not unbalance the scan or fake a self-reference.
    conn = _Recorder()
    query = (
        "WITH RECENT AS (SELECT * FROM ORDERS WHERE NOTE = '(a''b)') "
        "SELECT COUNT(*) FROM RECENT"
    )
    _run(conn.execute_scoped(
        query, {"ORDERS": 'SELECT "ID" FROM "SCOTT"."ORDERS"'}
    ))
    (sql, _), = conn.executed
    assert sql.startswith('WITH "ORDERS" AS (')
    assert sql.endswith("SELECT COUNT(*) FROM RECENT")


def test_qualified_scope_key_shadows_the_unqualified_reference():
    # scan_touched_objects matches the bare leaf, so the scope key arrives
    # qualified while the query references the object unqualified — the
    # CTE must be named with the LEAF so the shadow lands.
    conn = _Recorder()
    _run(conn.execute_scoped(
        "SELECT * FROM ORDERS",
        {"SCOTT.ORDERS": 'SELECT "ID" FROM "SCOTT"."ORDERS"'},
    ))
    (sql, _), = conn.executed
    assert sql == (
        'WITH "ORDERS" AS (SELECT "ID" FROM "SCOTT"."ORDERS") '
        "SELECT * FROM ORDERS"
    )


def test_quoted_qualified_scope_key_shadows_the_unqualified_reference():
    # list_tables' fully_qualified form carries literal double quotes;
    # the leaf must come out unquoted or the CTE name would double-quote.
    conn = _Recorder()
    _run(conn.execute_scoped(
        "SELECT * FROM ORDERS",
        {'"SCOTT"."ORDERS"': 'SELECT "ID" FROM "SCOTT"."ORDERS"'},
    ))
    (sql, _), = conn.executed
    assert sql.startswith('WITH "ORDERS" AS (')


def test_two_scopes_with_the_same_leaf_name_are_refused():
    conn = _Recorder()
    with pytest.raises(ValueError, match="leaf name"):
        _run(conn.execute_scoped(
            "SELECT * FROM ORDERS",
            {
                "SCOTT.ORDERS": 'SELECT "ID" FROM "SCOTT"."ORDERS"',
                "STAGING.ORDERS": 'SELECT "ID" FROM "STAGING"."ORDERS"',
            },
        ))
    assert conn.executed == []


def test_empty_scopes_runs_the_query_unchanged():
    conn = _Recorder()
    _run(conn.execute_scoped("SELECT * FROM ORDERS", {}, max_rows=5))
    assert conn.executed == [("SELECT * FROM ORDERS", 5)]


def test_subject_bound_scope_lands_inside_the_cte():
    # The governed caller composes scopes with apply_access_policy(...,
    # subject=...) BEFORE calling execute_scoped, so the CTE body must carry
    # the already-bound quoted literal — no placeholder ever reaches the DB
    # (on Oracle a residual :subject would be an unbound bind variable).
    conn = _Recorder()
    policy = AccessPolicy(
        objects={
            ORDERS: ObjectPolicy(
                permission=Permission.READ,
                row_filters=("TENANT_ID = :subject",),
            )
        }
    )
    scoped = conn.apply_access_policy(ORDERS, policy, COLUMNS, subject="42")

    _run(conn.execute_scoped("SELECT SUM(TOTAL) FROM ORDERS", {"ORDERS": scoped}))

    (sql, _), = conn.executed
    assert "WHERE (TENANT_ID = '42')" in sql
    assert ":subject" not in sql
    assert sql.startswith(f'WITH "ORDERS" AS ({scoped})')


def test_non_string_query_is_refused():
    conn = _Recorder()
    with pytest.raises(ValueError, match="SQL query string"):
        _run(conn.execute_scoped(
            [{"$match": {}}],  # a pipeline is not Oracle input
            {"ORDERS": 'SELECT "ID" FROM "SCOTT"."ORDERS"'},
        ))
    assert conn.executed == []
