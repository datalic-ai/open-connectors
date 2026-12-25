"""execute_scoped — the conservative governed-execution seam for Neo4j.

Folding an access-policy scope into arbitrary Cypher safely would require
parsing the query (unlabeled nodes, variable-length paths, subqueries, and
procedures can all reach a scoped label), so this driver deliberately does
not attempt it. Pinned here:

- a payload that IS a driver-composed scoped read (matches a scope's own
  cypher) executes with that scope's bound parameters and a LIMIT cap;
- any other Cypher under a non-empty scope set is refused with ValueError,
  never run unfiltered (fail-closed);
- write clauses are refused by the Cypher read-only guard before any scope
  matching happens;
- with no scopes the payload delegates to the plain execute() path;
- max_rows caps the returned rows and drives the truncated flag.

Stubbed session/driver: ``_run_query`` is overridden to capture the Cypher
and parameters, so no live Neo4j is needed.
"""

import asyncio

import pytest

from datalic_db_core.read_only import ReadOnlyViolationError
from datalic_db_core import AccessPolicy, ObjectPolicy, ObjectRef, Permission
from datalic_neo4j.connector import Neo4jConnector


CUSTOMER = ObjectRef(database="neo4j", name="Customer")
PROPS = ["name", "score"]


def _scope(subject: str = "acme-42") -> dict:
    policy = AccessPolicy(
        objects={
            CUSTOMER: ObjectPolicy(
                permission=Permission.READ,
                deny_columns=frozenset(),
                row_filters=('{"property": "tenant_id", "equals": ":subject"}',),
            )
        }
    )
    return Neo4jConnector({}).apply_access_policy(
        CUSTOMER, policy, PROPS, subject=subject
    )


def _fake(records: list[dict] | None = None):
    captured: dict = {}

    class _Fake(Neo4jConnector):
        async def _run_query(self, cypher, **params):  # type: ignore[override]
            captured["cypher"] = cypher
            captured["params"] = params
            return list(records or [])

        async def execute(self, query, max_rows=1000, **kwargs):  # type: ignore[override]
            captured["plain_execute"] = query
            return "PLAIN"

    return _Fake.__new__(_Fake), captured


def test_scoped_read_passthrough_executes_with_bound_params():
    scope = _scope()
    conn, captured = _fake([{"name": "a", "score": 1}])
    response = asyncio.run(
        conn.execute_scoped(scope["cypher"], {"Customer": scope}, max_rows=1000)
    )
    assert captured["cypher"].startswith(scope["cypher"])
    assert captured["params"] == {"subject": "acme-42"}
    assert response.rows == [{"name": "a", "score": 1}]
    assert response.query_type == "cypher"


def test_scoped_read_matches_modulo_whitespace_and_semicolon():
    scope = _scope()
    conn, captured = _fake()
    sloppy = "  " + scope["cypher"].replace(" RETURN ", "\n  RETURN ") + " ;"
    asyncio.run(conn.execute_scoped(sloppy, {"Customer": scope}))
    # What runs is the scope's own cypher, not the sloppy payload text.
    assert captured["cypher"].startswith(scope["cypher"])


def test_arbitrary_cypher_under_a_scope_is_refused():
    scope = _scope()
    conn, _ = _fake()
    with pytest.raises(ValueError, match="refused"):
        asyncio.run(
            conn.execute_scoped(
                "MATCH (n:Customer) RETURN n", {"Customer": scope}
            )
        )


def test_arbitrary_cypher_touching_nothing_scoped_is_still_refused():
    # Without parsing we cannot prove the query avoids the scoped label —
    # an unlabeled MATCH reaches every node — so the conservative rule
    # refuses any non-scope payload while scopes exist.
    scope = _scope()
    conn, _ = _fake()
    with pytest.raises(ValueError):
        asyncio.run(
            conn.execute_scoped("MATCH (m:Other) RETURN m.id", {"Customer": scope})
        )


def test_write_clause_is_refused_before_scope_matching():
    scope = _scope()
    conn, _ = _fake()
    with pytest.raises(ReadOnlyViolationError):
        asyncio.run(
            conn.execute_scoped(
                "MATCH (n:`Customer`) DETACH DELETE n", {"Customer": scope}
            )
        )


def test_non_string_payload_is_refused():
    conn, _ = _fake()
    with pytest.raises(ValueError):
        asyncio.run(conn.execute_scoped({"cypher": "MATCH (n) RETURN n"}, {}))


def test_no_scopes_delegates_to_plain_execute():
    conn, captured = _fake()
    result = asyncio.run(
        conn.execute_scoped("MATCH (n:Anything) RETURN n.name", {})
    )
    assert result == "PLAIN"
    assert captured["plain_execute"] == "MATCH (n:Anything) RETURN n.name"


def test_max_rows_caps_rows_and_sets_truncated():
    scope = _scope()
    records = [{"name": f"r{i}", "score": i} for i in range(3)]
    conn, captured = _fake(records)
    response = asyncio.run(
        conn.execute_scoped(scope["cypher"], {"Customer": scope}, max_rows=2)
    )
    # One extra row is fetched to detect a further page.
    assert captured["cypher"].endswith("LIMIT 3")
    assert response.row_count == 2
    assert response.truncated is True
