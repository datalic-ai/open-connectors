"""The Bolt family's read path: guard anywhere in the query, READ sessions, graph identity.

Symptom that motivated this file: ``execute()`` ran only db-core's keyword
layer, which looks at the first word of the query, so
``MATCH (n) DETACH DELETE n`` — which starts with ``MATCH`` — ran as a "read"
and wiped a graph. Reads also opened default (write) sessions, and
``Result.data()`` flattened nodes to bare property maps, losing the element ids
a graph view needs to draw nodes and edges.
"""

from __future__ import annotations

import asyncio
from typing import Any

import neo4j
import pytest
from neo4j.graph import Graph, Node, Relationship

from datalic_db_core.read_only import ReadOnlyViolationError
from datalic_neo4j import Neo4jConnector
from datalic_neo4j.read_guard import (
    CypherReadOnlyError,
    cypher_refusal_reason,
    enforce_cypher_read_only,
    is_cypher_write,
)


READS = [
    "MATCH (n) RETURN n LIMIT 5",
    "MATCH (a:Person)-[r:KNOWS]->(b) RETURN a.name, count(r) ORDER BY a.name",
    "MATCH (n) WHERE n.note = 'please DELETE me; CREATE x' RETURN n",
    "MATCH (n) // SET in a comment\nRETURN n",
    "MATCH (n) RETURN n.created_at, n.settings, n.foreach_count",
    "CALL dbms.components() YIELD name, versions RETURN name, versions",
    "CALL db.labels() YIELD label RETURN label",
    "CALL { MATCH (n) RETURN n } RETURN count(*) AS c",
    "MATCH (n) RETURN n;",
    "UNWIND [1, 2] AS x RETURN x",
]

WRITES = [
    "MATCH (n) DETACH DELETE n",
    "MATCH (n) DELETE n",
    "MATCH (n:Person) SET n.flag = true RETURN n",
    "MATCH (n) REMOVE n.flag",
    "MATCH (a), (b) MERGE (a)-[:R]->(b)",
    "MATCH (n) WITH n CREATE (m:Copy) RETURN m",
    "LOAD CSV FROM 'file:///x.csv' AS row RETURN row",
    "MATCH (n) FOREACH (x IN [1] | SET n.v = x)",
    "INSERT (:Evil {id: 1})",
    "MATCH (a) INSERT (a)-[:X]->(:Evil)",
    "CYPHER 25 insert (:Evil)",
    "DROP INDEX idx",
    "CALL apoc.do.when(true, 'CREATE (n)', '', {}) YIELD value RETURN value",
    "CALL apoc.periodic.commit('MATCH (n) DELETE n', {})",
    "CALL apoc.load.jdbc('jdbc:x', 'select 1') YIELD row RETURN row",
    "CALL apoc.trigger.add('t', 'CREATE (n)', {})",
    "CALL db.index.fulltext.createNodeIndex('i', ['L'], ['p'])",
    "CALL dbms.setConfigValue('k', 'v')",
    "CALL dbms.cluster.overview()",
    "MATCH (n) RETURN n; MATCH (m) DETACH DELETE m",
    "MATCH (n) WHERE n.x = 'unterminated RETURN n",
]


@pytest.mark.parametrize("cypher", READS)
def test_reads_pass(cypher: str) -> None:
    assert cypher_refusal_reason(cypher) is None
    enforce_cypher_read_only(cypher)


@pytest.mark.parametrize("cypher", WRITES)
def test_writes_anywhere_in_the_query_are_refused(cypher: str) -> None:
    assert is_cypher_write(cypher)
    with pytest.raises(CypherReadOnlyError):
        enforce_cypher_read_only(cypher)


def test_refusal_is_both_read_only_and_value_error() -> None:
    """Old callers caught db-core's ValueError; the agent expects the
    canonical non-retriable ReadOnlyViolationError. The refusal is both."""
    with pytest.raises(ReadOnlyViolationError):
        enforce_cypher_read_only("MATCH (n) DETACH DELETE n")
    with pytest.raises(ValueError):
        enforce_cypher_read_only("MATCH (n) DETACH DELETE n")


def test_non_string_fails_closed() -> None:
    assert cypher_refusal_reason(42) is not None  # type: ignore[arg-type]


# ---------------------------------------------------------------------------
# Connector wiring — a fake driver that records sessions and serves records
# ---------------------------------------------------------------------------


class _Record:
    def __init__(self, data: dict[str, Any]) -> None:
        self._data = data

    def items(self) -> list[tuple[str, Any]]:
        return list(self._data.items())


class _Result:
    def __init__(self, rows: list[dict[str, Any]]) -> None:
        self._rows = [_Record(r) for r in rows]

    def __aiter__(self) -> "_Result":
        self._it = iter(self._rows)
        return self

    async def __anext__(self) -> _Record:
        try:
            return next(self._it)
        except StopIteration:
            raise StopAsyncIteration

    async def data(self) -> list[dict[str, Any]]:  # pragma: no cover - must not be used
        raise AssertionError("Result.data() flattens graph values; iterate records")


class _Session:
    def __init__(self, driver: "_Driver") -> None:
        self.driver = driver

    async def run(self, cypher: str, **params: Any) -> _Result:
        self.driver.ran.append(cypher)
        return _Result(self.driver.rows)

    async def __aenter__(self) -> "_Session":
        return self

    async def __aexit__(self, *exc: Any) -> bool:
        return False


class _Driver:
    def __init__(self, rows: list[dict[str, Any]]) -> None:
        self.rows = rows
        self.ran: list[str] = []
        self.sessions: list[dict[str, Any]] = []

    def session(self, **kwargs: Any) -> _Session:
        self.sessions.append(kwargs)
        return _Session(self)


def _conn(rows: list[dict[str, Any]]) -> tuple[Neo4jConnector, _Driver]:
    conn = Neo4jConnector({"database": "neo4j"})
    driver = _Driver(rows)
    conn._driver = driver  # type: ignore[assignment]
    return conn, driver


def test_execute_refuses_a_mid_query_write_before_the_server() -> None:
    conn, driver = _conn([])
    with pytest.raises(ReadOnlyViolationError):
        asyncio.run(conn.execute("MATCH (n) DETACH DELETE n"))
    with pytest.raises(ReadOnlyViolationError):
        asyncio.run(conn.count_query("MATCH (n) SET n.x = 1 RETURN n"))
    with pytest.raises(ReadOnlyViolationError):
        asyncio.run(conn.explain("MATCH (n) DELETE n", analyze=True))
    assert driver.ran == []


def test_reads_open_read_access_sessions() -> None:
    conn, driver = _conn([{"x": 1}])
    asyncio.run(conn.execute("RETURN 1 AS x"))
    assert driver.sessions == [{"database": "neo4j", "default_access_mode": neo4j.READ_ACCESS}]


def test_nodes_and_relationships_keep_their_identity() -> None:
    graph = Graph()
    a = Node(graph, "4:db:1", 1, {"Person"}, {"name": "Ana"})
    b = Node(graph, "4:db:2", 2, {"Movie"}, {"title": "T"})
    rel = Relationship(graph, "5:db:9", 9, {"role": "lead"})
    rel._start_node, rel._end_node = a, b
    conn, _ = _conn([{"a": a, "r": rel}])
    row = asyncio.run(conn.execute("MATCH (a)-[r]->(b) RETURN a, r")).rows[0]
    assert row["a"] == {"name": "Ana", "_id": "4:db:1", "_labels": ["Person"]}
    assert row["r"]["_id"] == "5:db:9"
    assert row["r"]["_start"] == "4:db:1" and row["r"]["_end"] == "4:db:2"
    assert row["r"]["role"] == "lead"


def test_describe_table_still_reads_node_properties() -> None:
    """describe_table receives raw nodes now; it must still list properties and
    skip the identity keys."""
    graph = Graph()
    node = Node(graph, "4:db:1", 1, {"Person"}, {"name": "Ana", "born": 1990})
    conn, _ = _conn([{"n": node, "cnt": 1}])
    cols = asyncio.run(conn.describe_table("Person")).columns
    assert sorted(c.name for c in cols) == ["born", "name"]


@pytest.mark.parametrize("cypher", [
    "USE other MATCH (n) RETURN n",
    "CALL db.createLabel('X')",
    "CALL db.createProperty('p')",
    "CALL apoc.systemdb.execute('SHOW USERS')",
    "CALL apoc.custom.declareProcedure('p() :: (x::INT)', 'RETURN 1 AS x')",
    "CALL apoc.uuid.install('L')",
    "CALL apoc.ttl.expire(n, 1, 's')",
    "CALL apoc.static.set('k', 'v')",
    "CALL apoc.export.csv.all('x.csv', {})",
    "CALL apoc.import.csv([], [], {})",
    "CALL apoc.graph.fromCypher('MATCH (n) DELETE n', {}, 'g', {})",
    "CALL gds.graph.project('g', 'A', 'R')",
    "CALL gds.graph.drop('g')",
    "CALL gds.pageRank.write('g', {writeProperty: 'pr'})",
    "CALL gds.alpha.node2vec.mutate('g', {})",
])
def test_gateway_era_writes_are_refused(cypher: str) -> None:
    """Refusals carried over from a former, stricter Cypher check that was
    merged into this guard (one implementation)."""
    assert is_cypher_write(cypher)


@pytest.mark.parametrize("cypher", [
    "CALL gds.pageRank.stream('g') YIELD nodeId, score RETURN nodeId, score",
    "MATCH (n) RETURN n.use, n.user",
    "CALL apoc.meta.schema()",
])
def test_reads_that_look_close_still_pass(cypher: str) -> None:
    assert cypher_refusal_reason(cypher) is None


def test_connectors_publish_their_guard_to_db_core() -> None:
    from datalic_db_core import ReadOnlyQueryError, enforce_read_only_native
    from datalic_neo4j.memgraph import MemgraphConnector
    from datalic_neo4j.read_guard import enforce_memgraph_read_only

    assert Neo4jConnector.read_only_guard is enforce_cypher_read_only
    assert MemgraphConnector.read_only_guard is enforce_memgraph_read_only
    assert enforce_read_only_native("MATCH (n) RETURN n", "neo4j", connector=Neo4jConnector)
    with pytest.raises(ReadOnlyQueryError):
        enforce_read_only_native("MATCH (n) DETACH DELETE n", "neo4j", connector=Neo4jConnector)
    with pytest.raises(ReadOnlyQueryError):
        enforce_read_only_native("STORAGE MODE IN_MEMORY_ANALYTICAL", "memgraph",
                                 connector=MemgraphConnector)
