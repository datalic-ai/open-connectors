"""``analyze_column``'s ``where_clause`` goes through the Cypher read guard.

Symptom that motivated this: the predicate was spliced into every profile
query unchecked; the read session refuses writes on Neo4j, but Memgraph does
not enforce Bolt's read access mode, so ``true) CREATE (x:Y) WITH n WHERE
(true`` would have written through a "read".
"""

from __future__ import annotations

import pytest

from datalic_neo4j import MemgraphConnector, Neo4jConnector


@pytest.mark.parametrize("cls", [Neo4jConnector, MemgraphConnector])
@pytest.mark.parametrize("clause", [
    "true) CREATE (x:Y) WITH n WHERE (true",
    "true) DETACH DELETE n WITH n WHERE (true",
    "true) SET n.x = 1 WITH n WHERE (true",
])
async def test_a_writing_where_clause_is_refused_before_any_query(cls, clause):
    conn = cls({"uri": "bolt://127.0.0.1:1", "user": "u", "password": "p"})
    ran: list[str] = []

    async def _no_connect():
        return None

    async def _record(cypher, **params):
        ran.append(cypher)
        return []

    conn.connect = _no_connect
    conn._run_query = _record
    with pytest.raises(Exception) as info:
        await conn.analyze_column(table="Person", column="age", where_clause=clause)
    assert "read" in str(info.value).lower() or "refus" in str(info.value).lower()
    assert ran == []
