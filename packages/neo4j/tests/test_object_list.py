"""Neo4j object catalog (datalic_db_core.SupportsObjectList).

Pins the graph-DB taxonomy the object browser renders: node labels,
relationship types, property keys, constraints, indexes, procedures, and
functions — and NO tables (Neo4j is a property graph, not relational). The
Cypher each category runs lives in this repo; these tests fake
_run_query to capture the Cypher and return canned single-column records.
"""

import asyncio

from datalic_db_core.objects import SupportsObjectList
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


def test_connector_supports_object_list():
    conn, _ = _make_conn()
    assert isinstance(conn, SupportsObjectList)


def test_category_keys_and_order():
    conn, _ = _make_conn()
    cats = asyncio.run(conn.list_object_categories())
    assert [c.key for c in cats] == [
        "node_labels", "rel_types", "property_keys",
        "constraints", "indexes", "procedures", "functions",
    ]
    # node_labels and rel_types expand to their property keys.
    by_key = {c.key: c for c in cats}
    assert by_key["node_labels"].has_children is True
    assert by_key["rel_types"].has_children is True
    assert by_key["property_keys"].has_children is False
    # Constraints and indexes carry a createStatement so the browser can show
    # their CREATE Cypher (has_ddl=True). The schema-less graph objects (labels,
    # relationship types, property keys) and the server-provided
    # procedures/functions have no CREATE form, so has_ddl stays False.
    assert by_key["constraints"].has_ddl is True
    assert by_key["indexes"].has_ddl is True
    for key in ("node_labels", "rel_types", "property_keys", "procedures", "functions"):
        assert by_key[key].has_ddl is False


def test_unknown_category_raises():
    conn, _ = _make_conn()
    try:
        asyncio.run(conn.list_objects("bogus"))
    except ValueError as e:
        assert "bogus" in str(e)
    else:
        raise AssertionError("expected ValueError for unknown category")


def test_node_labels_runs_db_labels():
    conn, captured = _make_conn([{"label": "Person"}, {"label": "Movie"}])
    objs = asyncio.run(conn.list_objects("node_labels"))
    assert "db.labels()" in captured[0]
    assert [o.name for o in objs] == ["Person", "Movie"]
    assert all(o.category == "node_labels" for o in objs)
    assert all(o.native_type == "LABEL" for o in objs)


def test_rel_types_runs_relationship_types():
    conn, captured = _make_conn([{"relationshipType": "ACTED_IN"}])
    objs = asyncio.run(conn.list_objects("rel_types"))
    assert "db.relationshipTypes()" in captured[0]
    assert [o.name for o in objs] == ["ACTED_IN"]
    assert objs[0].category == "rel_types"
    assert objs[0].native_type == "RELATIONSHIP"


def test_property_keys_runs_property_keys():
    conn, captured = _make_conn([{"propertyKey": "name"}, {"propertyKey": "born"}])
    objs = asyncio.run(conn.list_objects("property_keys"))
    assert "db.propertyKeys()" in captured[0]
    assert [o.name for o in objs] == ["name", "born"]
    assert all(o.category == "property_keys" for o in objs)


def test_constraints_runs_show_constraints():
    conn, captured = _make_conn([{"name": "person_name_unique"}])
    objs = asyncio.run(conn.list_objects("constraints"))
    assert "SHOW CONSTRAINTS" in captured[0]
    assert [o.name for o in objs] == ["person_name_unique"]
    assert objs[0].category == "constraints"
    assert objs[0].native_type == "CONSTRAINT"


def test_indexes_runs_show_indexes():
    conn, captured = _make_conn([{"name": "idx_person_name"}])
    objs = asyncio.run(conn.list_objects("indexes"))
    assert "SHOW INDEXES" in captured[0]
    assert [o.name for o in objs] == ["idx_person_name"]
    assert objs[0].category == "indexes"


def test_procedures_runs_show_procedures():
    conn, captured = _make_conn([{"name": "db.labels"}])
    objs = asyncio.run(conn.list_objects("procedures"))
    assert "SHOW PROCEDURES" in captured[0]
    assert [o.name for o in objs] == ["db.labels"]
    assert objs[0].category == "procedures"
    assert objs[0].native_type == "PROCEDURE"


def test_functions_runs_show_functions():
    conn, captured = _make_conn([{"name": "toFloat"}])
    objs = asyncio.run(conn.list_objects("functions"))
    assert "SHOW FUNCTIONS" in captured[0]
    assert [o.name for o in objs] == ["toFloat"]
    assert objs[0].category == "functions"
    assert objs[0].native_type == "FUNCTION"
