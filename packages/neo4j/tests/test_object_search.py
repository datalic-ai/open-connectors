"""Neo4j object search (datalic_db_core.SupportsObjectSearch).

Pins the cross-connection name search powering the command palette: scan the
graph's object names (node labels, relationship types, constraints, indexes)
for a case-insensitive substring, build DbObject hits with the same category
keys the object tree uses, then defer ranking to the shared dialect-agnostic
rank_object_matches (exact < prefix < substring, then name). The catalog Cypher
lives in this repo; these tests fake _run_query to return per-source
canned rows keyed by which catalog call was issued.
"""

import asyncio

from datalic_db_core.objects import (
    MATCH_EXACT,
    MATCH_PREFIX,
    MATCH_SUBSTRING,
    SupportsObjectSearch,
)
from datalic_neo4j.connector import Neo4jConnector


def _make_conn(*, labels=None, rel_types=None, constraints=None, indexes=None):
    """Connector whose _run_query returns per-catalog canned rows.

    Dispatches on the Cypher text so each of the four search sources can return
    its own rows, mirroring how a real server answers the distinct SHOW / CALL
    statements.
    """
    captured: list[str] = []

    class _Fake(Neo4jConnector):
        async def _run_query(self, cypher, **params):  # type: ignore[override]
            captured.append(cypher)
            if "db.labels()" in cypher:
                return [{"label": n} for n in (labels or [])]
            if "db.relationshipTypes()" in cypher:
                return [{"relationshipType": n} for n in (rel_types or [])]
            if "SHOW CONSTRAINTS" in cypher:
                return [{"name": n} for n in (constraints or [])]
            if "SHOW INDEXES" in cypher:
                return [{"name": n} for n in (indexes or [])]
            raise AssertionError(f"unexpected Cypher: {cypher}")

    conn = _Fake.__new__(_Fake)
    return conn, captured


def test_connector_supports_object_search():
    conn, _ = _make_conn()
    assert isinstance(conn, SupportsObjectSearch)


def test_search_matches_across_sources_case_insensitive():
    conn, captured = _make_conn(
        labels=["Person", "Movie", "Production"],
        rel_types=["ACTED_IN", "DIRECTED", "PRODUCED"],
        constraints=["person_name_unique"],
        indexes=["idx_production_year"],
    )
    hits = asyncio.run(conn.search_objects("prod"))
    names = {h.name for h in hits}
    # "prod" matches Production (label), PRODUCED (rel type),
    # idx_production_year (index) — case-insensitively. Person/Movie/etc don't.
    assert names == {"Production", "PRODUCED", "idx_production_year"}
    # Each hit carries the object-tree category key.
    by_name = {h.name: h for h in hits}
    assert by_name["Production"].category == "node_labels"
    assert by_name["PRODUCED"].category == "rel_types"
    assert by_name["idx_production_year"].category == "indexes"
    # All four catalogs are scanned.
    assert any("db.labels()" in c for c in captured)
    assert any("db.relationshipTypes()" in c for c in captured)
    assert any("SHOW CONSTRAINTS" in c for c in captured)
    assert any("SHOW INDEXES" in c for c in captured)


def test_search_ranks_exact_then_prefix_then_substring():
    conn, _ = _make_conn(
        labels=["Movie", "MovieRole", "TopMovie"],
    )
    hits = asyncio.run(conn.search_objects("movie"))
    assert [h.name for h in hits] == ["Movie", "MovieRole", "TopMovie"]
    assert hits[0].meta["match"] == MATCH_EXACT
    assert hits[1].meta["match"] == MATCH_PREFIX
    assert hits[2].meta["match"] == MATCH_SUBSTRING


def test_search_respects_limit_after_ranking():
    conn, _ = _make_conn(
        labels=["Alpha", "Alphabet", "Alphanumeric", "Alphard"],
    )
    hits = asyncio.run(conn.search_objects("alph", limit=2))
    # Exact "Alpha" first, then the prefix matches sorted by name; capped at 2.
    assert len(hits) == 2
    assert hits[0].name == "Alpha"


def test_search_no_matches_returns_empty():
    conn, _ = _make_conn(
        labels=["Person", "Movie"],
        rel_types=["ACTED_IN"],
    )
    hits = asyncio.run(conn.search_objects("zzz"))
    assert hits == []
