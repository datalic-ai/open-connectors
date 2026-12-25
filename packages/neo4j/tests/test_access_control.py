"""Neo4j enforce_read_only tests."""

from __future__ import annotations

import pytest
from datalic_db_core.read_only import ReadOnlyViolationError

from datalic_neo4j import Neo4jConnector


def _conn():
    return Neo4jConnector({"uri": "bolt://localhost:7687", "user": "neo4j", "password": "pw"})


class TestCypherMutations:
    @pytest.mark.parametrize("cypher", [
        "CREATE (p:Person {name: 'a'})",
        "MATCH (n) DELETE n",
        "MATCH (n) DETACH DELETE n",
        "MATCH (n) SET n.x = 1",
        "MATCH (n) REMOVE n.label",
        "MERGE (a:Person {name: 'a'})",
        "LOAD CSV FROM 'file.csv' AS line CREATE (n:Row {data: line})",
        "create (n:test)",  # case-insensitive
    ])
    def test_blocked(self, cypher: str) -> None:
        with pytest.raises(ReadOnlyViolationError):
            _conn().enforce_read_only(cypher)


class TestApocMutations:
    @pytest.mark.parametrize("cypher", [
        "CALL apoc.create.node(['Person'], {name:'a'})",
        "CALL apoc.refactor.cloneNodes([n])",
        "CALL apoc.merge.node(['Person'], {name:'a'})",
        "CALL apoc.periodic.iterate('MATCH (n) RETURN n', 'DELETE n', {})",
        "CALL apoc.cypher.doIt('CREATE (n)', {})",
        "CALL apoc.cypher.runWrite('CREATE (n)', {})",
        "CALL apoc.nodes.delete(n)",
        "CALL apoc.relationships.delete(r)",
    ])
    def test_blocked(self, cypher: str) -> None:
        with pytest.raises(ReadOnlyViolationError):
            _conn().enforce_read_only(cypher)


class TestDBMSAdmin:
    @pytest.mark.parametrize("cypher", [
        "CREATE USER alice SET PASSWORD 'pw'",
        "CREATE ROLE analyst",
        "GRANT ROLE analyst TO alice",
        "DROP USER alice",
        "DROP ROLE analyst",
    ])
    def test_blocked(self, cypher: str) -> None:
        """Admin always blocked."""
        with pytest.raises(ReadOnlyViolationError):
            _conn().enforce_read_only(cypher)


class TestAllowedReads:
    @pytest.mark.parametrize("cypher", [
        "MATCH (n) RETURN n",
        "MATCH (p:Person) WHERE p.age > 30 RETURN p.name",
        "MATCH (a)-[r:KNOWS]->(b) RETURN a, b",
        "CALL db.labels()",
        "CALL db.schema.visualization()",
        "EXPLAIN MATCH (n) RETURN n",
        "PROFILE MATCH (n) RETURN n",
    ])
    def test_allowed(self, cypher: str) -> None:
        _conn().enforce_read_only(cypher)
