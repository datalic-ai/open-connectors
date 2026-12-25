"""Neo4j object DDL (datalic_db_core.SupportsObjectDDL).

Pins which graph objects expose a CREATE/definition and how it's fetched:
Neo4j's SHOW CONSTRAINTS / SHOW INDEXES each yield a createStatement column,
so object DDL is looking up the row whose name matches and returning its
createStatement. The schema-less objects (node labels, relationship types,
property keys) and the server-provided procedures/functions have no CREATE
form, so those categories raise ValueError before any Cypher runs.
The Cypher lives in this repo; these tests fake _run_query to capture
the Cypher and return canned createStatement rows.
"""

import asyncio

from datalic_db_core.objects import SupportsObjectDDL
from datalic_neo4j.connector import Neo4jConnector


def _make_conn(records=None):
    """Connector whose _run_query records the Cypher and returns canned rows."""
    captured: list[str] = []

    class _Fake(Neo4jConnector):
        async def _run_query(self, cypher, **params):  # type: ignore[override]
            captured.append(cypher)
            return list(records or [])

    conn = _Fake.__new__(_Fake)
    return conn, captured


def test_connector_supports_object_ddl():
    conn, _ = _make_conn()
    assert isinstance(conn, SupportsObjectDDL)


def test_constraint_ddl_returns_create_statement():
    conn, captured = _make_conn([
        {"name": "person_name_unique",
         "createStatement": "CREATE CONSTRAINT person_name_unique FOR (n:Person) REQUIRE n.name IS UNIQUE"},
        {"name": "movie_title_unique",
         "createStatement": "CREATE CONSTRAINT movie_title_unique FOR (n:Movie) REQUIRE n.title IS UNIQUE"},
    ])
    ddl = asyncio.run(conn.get_object_ddl("movie_title_unique", "constraints"))
    assert "SHOW CONSTRAINTS" in captured[0]
    assert "createStatement" in captured[0]
    assert ddl == "CREATE CONSTRAINT movie_title_unique FOR (n:Movie) REQUIRE n.title IS UNIQUE"


def test_index_ddl_returns_create_statement():
    conn, captured = _make_conn([
        {"name": "idx_person_name",
         "createStatement": "CREATE INDEX idx_person_name FOR (n:Person) ON (n.name)"},
    ])
    ddl = asyncio.run(conn.get_object_ddl("idx_person_name", "indexes"))
    assert "SHOW INDEXES" in captured[0]
    assert "createStatement" in captured[0]
    assert ddl == "CREATE INDEX idx_person_name FOR (n:Person) ON (n.name)"


def test_non_ddl_category_raises_without_running_cypher():
    # Node labels / relationship types / property keys / procedures / functions
    # are schema-less or server-provided — no CREATE form — and must raise
    # before any Cypher is issued.
    for category in ("node_labels", "rel_types", "property_keys", "procedures", "functions"):
        conn, captured = _make_conn([{"name": "x", "createStatement": "..."}])
        try:
            asyncio.run(conn.get_object_ddl("x", category))
        except ValueError as e:
            assert category in str(e)
            assert "no DDL" in str(e)
        else:
            raise AssertionError(f"expected ValueError for category {category}")
        assert captured == [], "no Cypher should run for a non-DDL category"


def test_unknown_category_raises_without_running_cypher():
    conn, captured = _make_conn([{"name": "x", "createStatement": "..."}])
    try:
        asyncio.run(conn.get_object_ddl("x", "bogus"))
    except ValueError as e:
        assert "bogus" in str(e)
        assert "no DDL" in str(e)
    else:
        raise AssertionError("expected ValueError for unknown category")
    assert captured == []


def test_missing_constraint_raises():
    conn, _ = _make_conn([
        {"name": "person_name_unique", "createStatement": "CREATE CONSTRAINT ..."},
    ])
    try:
        asyncio.run(conn.get_object_ddl("does_not_exist", "constraints"))
    except ValueError as e:
        assert "does_not_exist" in str(e)
        assert "not found" in str(e)
    else:
        raise AssertionError("expected ValueError for missing object")


def test_missing_index_raises():
    conn, _ = _make_conn([
        {"name": "idx_person_name", "createStatement": "CREATE INDEX ..."},
    ])
    try:
        asyncio.run(conn.get_object_ddl("does_not_exist", "indexes"))
    except ValueError as e:
        assert "does_not_exist" in str(e)
        assert "not found" in str(e)
    else:
        raise AssertionError("expected ValueError for missing object")


def test_blank_create_statement_raises():
    # Some index types (e.g. token lookup) can report an empty createStatement;
    # returning "" would mislead the browser, so we raise instead.
    conn, _ = _make_conn([
        {"name": "lookup_idx", "createStatement": ""},
    ])
    try:
        asyncio.run(conn.get_object_ddl("lookup_idx", "indexes"))
    except ValueError as e:
        assert "lookup_idx" in str(e)
        assert "createStatement" in str(e)
    else:
        raise AssertionError("expected ValueError for blank createStatement")
