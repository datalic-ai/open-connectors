"""The openCypher and Gremlin read guards refuse writes and keep reads working.

Symptom the guards exist to prevent: a keyword/substring check (".drop()",
"addV(") let writes through when spelled differently (``drop ()``,
``__.addV()`` inside a child traversal, a lambda, a second statement), and
refused reads whose string literals or property names spelled a write word.
"""

from __future__ import annotations

import pytest

from datalic_db_core.read_guard import ReadOnlyQueryError
from datalic_neptune.read_guard import (
    CYPHER_READ_KEYWORDS,
    CYPHER_START_KEYWORDS,
    CYPHER_WRITE_KEYWORDS,
    GREMLIN_DENIED_STEPS,
    GREMLIN_READ_STEPS,
    cypher_top_level_tail,
    enforce_cypher_filter_expression,
    enforce_gremlin_filter_steps,
    enforce_read_only_gremlin,
    enforce_read_only_opencypher,
    is_read_only_gremlin,
    is_read_only_opencypher,
)

CYPHER_BYPASS = [
    "CREATE (n:X {a: 1})",
    "MATCH (n) DELETE n",
    "MATCH (n) DETACH DELETE n",
    "MATCH (n) SET n.a = 1 RETURN n",
    "MATCH (n) SET n:Extra",
    "MATCH (n) REMOVE n.a",
    "MERGE (n:X {id: 1}) RETURN n",
    "MATCH (n) MERGE (n)-[:R]->(m:Y) RETURN m",
    "MATCH (n) FOREACH (x IN [1] | SET n.a = x)",
    "CALL db.labels()",
    "MATCH (n) CALL { WITH n DELETE n } RETURN 1",
    "LOAD CSV FROM 'http://x' AS row CREATE (:X)",
    "DROP INDEX i",
    "MATCH (n) WITH n MATCH (m) CREATE (n)-[:R]->(m)",
    "MATCH (n) RETURN n UNION MATCH (m) DELETE m",
    "match (n) detach delete n",
    "MaTcH (n) SeT n.a = 1",
    "/* MATCH (n) RETURN n */ CREATE (x)",
    "// only reading\nCREATE (x)",
    "MATCH (n) RETURN n; CREATE (x)",
    "MATCH (n) RETURN n;;",
    "RETURN 'open",
    "RETURN 1 /* open",
    "MATCH (n:`open) RETURN n",
    "MATCH (n RETURN n",
    "MATCH (n) RETURN apoc.create.node(['X'], {})",
    "MATCH (n) RETURN neptune.algo.pageRank(n)",
    "EXPLAIN MATCH (n) RETURN n",
    "PROFILE MATCH (n) RETURN n",
    "USE other MATCH (n) RETURN n",
    "MATCH (n) WHERE n.a = 1 SET n.b = 2",
    "UNWIND [1, 2] AS x CREATE (:X {v: x})",
    "",
    "  ",
    "MATCH (n) RETURN n ; CREATE (x)",
    "MATCH (n) RETURN n # CREATE (x)",
]

CYPHER_LEGIT = [
    "MATCH (n:Person) RETURN n.name AS name LIMIT 10",
    "MATCH (a:Person)-[r:KNOWS]->(b) WHERE a.age > 30 RETURN a.name, count(b) AS n ORDER BY n DESC",
    "OPTIONAL MATCH (a)-[:R*1..3]->(b) RETURN DISTINCT b.id",
    "MATCH (n) WITH n, size((n)--()) AS deg WHERE deg > 2 RETURN n.id, deg SKIP 5 LIMIT 5",
    "UNWIND [1, 2, 3] AS x RETURN x * 2 AS y",
    "MATCH (n) RETURN CASE WHEN n.a IS NULL THEN 'none' ELSE n.a END AS a",
    "MATCH (n) WHERE n.name STARTS WITH 'A' AND NOT n.x CONTAINS 'b' RETURN n",
    "MATCH (n:Set:Delete) RETURN n.set, n.delete, n.create",
    "MATCH ()-[r:CREATE|MERGE]->() RETURN type(r)",
    "MATCH (n) RETURN {set: n.a, remove: n.b} AS m",
    "RETURN 'CREATE (x); DELETE n' AS note",
    "MATCH (n) /* SET n.a = 1 */ RETURN n // DELETE n",
    "MATCH (n) WHERE n.t > datetime('2020-01-01T00:00:00Z') RETURN n",
    "MATCH (n) RETURN n.a AS a UNION ALL MATCH (m) RETURN m.a AS a",
    "MATCH (n) WHERE n.id = $id RETURN n;",
    "MATCH (n) WHERE exists(n.updated_by) RETURN n.created_at",
]

GREMLIN_BYPASS = [
    "g.addV('x')",
    "g.V().addE('r').to(__.V(1))",
    "g.V(1).property('a', 1)",
    "g.V().drop()",
    "g.V().drop ()",
    "g.E().hasLabel('r').drop()",
    "g.V().sideEffect(__.drop())",
    "g.V().map(__.addV('y'))",
    "g.V().where(__.out().drop())",
    "g.V().union(__.identity(), __.addV('z'))",
    "g.V().coalesce(__.values('a'), __.property('a', 1))",
    "g.mergeV([(T.label): 'x'])",
    "g.V().mergeE([a: 1])",
    "g.io('file.xml').read()",
    "g.call('tinker.search')",
    "g.withComputer().V().pageRank()",
    "g.V().program(x)",
    "g.V().map{ it.get() }",
    "g.V().filter(Lambda.function('x'))",
    "g.V().values(\"${System.exit(0)}\")",
    "graph.addVertex('x')",
    "System.exit(0)",
    "new File('/etc/passwd').text",
    "x = g.V(); x.drop()",
    "g.V(); g.addV('x')",
    "g.V().count();;",
    "g.V() // comment",
    "g.V() /* c */",
    "g.V().constant(Runtime.getRuntime())",
    "g.V().has('a', 'open)",
    "g.V().out(",
    "g.V().iterate()",
    "g.V().as('a').addE('r').from('a')",
    "g.V().unknownStep()",
    "g.V().values('''x''')",
    "",
    "g",
    "g.V().values('a').with(Foo.bar)",
]

GREMLIN_LEGIT = [
    "g.V().hasLabel('person').values('name').limit(10)",
    "g.V().has('person', 'age', gt(30)).out('knows').valueMap('name', 'age')",
    "g.V().has('age', P.between(20, 40).and(P.neq(33))).count()",
    "g.V().hasLabel('person').group().by('team').by(count())",
    "g.V().hasLabel('person').groupCount().by('team')",
    "g.V().hasLabel('person').order().by('age', Order.desc).range(0, 5).elementMap()",
    "g.V().hasLabel('person').project('n', 'deg').by('name').by(__.both().count())",
    "g.V(1).repeat(out('knows')).times(2).path().by('name')",
    "g.V().where(__.out('knows').count().is(gt(1))).values('name')",
    "g.V().has('name', TextP.containing('drop')).values('property')",
    "g.V().has('note', 'addV(x); drop()').id()",
    "g.E().hasLabel('knows').has('since', within(2019, 2020)).count()",
    "g.V().coalesce(values('nick'), constant('none'))",
    "g.V().values('age').fold().unfold().mean()",
    "g.with('evaluationTimeout', 1000).V().limit(1)",
    "g.V().hasLabel('a').order().by(T.id, Order.asc).limit(-1)",
    "g.inject(1)",
    "g.V().values('age').math('_ * 2').toList();",
    "g.V().outE('knows').inV().dedup().by(id).label()",
    "g.V().choose(has('age'), values('age'), constant(-1))",
]


@pytest.mark.parametrize("query", CYPHER_BYPASS)
def test_cypher_bypass_refused(query: str) -> None:
    with pytest.raises(ReadOnlyQueryError):
        enforce_read_only_opencypher(query)
    assert is_read_only_opencypher(query) is False


@pytest.mark.parametrize("query", CYPHER_LEGIT)
def test_cypher_reads_pass(query: str) -> None:
    assert enforce_read_only_opencypher(query) == query.strip().rstrip(";")


@pytest.mark.parametrize("query", GREMLIN_BYPASS)
def test_gremlin_bypass_refused(query: str) -> None:
    with pytest.raises(ReadOnlyQueryError):
        enforce_read_only_gremlin(query)
    assert is_read_only_gremlin(query) is False


@pytest.mark.parametrize("query", GREMLIN_LEGIT)
def test_gremlin_reads_pass(query: str) -> None:
    assert enforce_read_only_gremlin(query) == query.strip().rstrip(";")


@pytest.mark.parametrize("query", [None, 1, ["MATCH (n) RETURN n"], {"q": 1}])
def test_non_string_refused(query: object) -> None:
    with pytest.raises(ReadOnlyQueryError):
        enforce_read_only_opencypher(query)
    with pytest.raises(ReadOnlyQueryError):
        enforce_read_only_gremlin(query)


def test_vocabulary_pinned() -> None:
    assert CYPHER_WRITE_KEYWORDS == frozenset({
        "CREATE", "MERGE", "DELETE", "DETACH", "SET", "REMOVE", "DROP", "FOREACH", "CALL",
        "LOAD"})
    assert CYPHER_START_KEYWORDS == frozenset({"MATCH", "OPTIONAL", "WITH", "UNWIND", "RETURN"})
    assert not (CYPHER_WRITE_KEYWORDS & CYPHER_READ_KEYWORDS)
    for step in ("addV", "addE", "property", "drop", "sideEffect", "io", "call", "program",
                 "mergeV", "mergeE", "withComputer"):
        assert step in GREMLIN_DENIED_STEPS
    assert not (GREMLIN_DENIED_STEPS & GREMLIN_READ_STEPS)


def test_cypher_filter_expression() -> None:
    expr = "n.a = 1 AND n.b IN [1, 2]"
    assert enforce_cypher_filter_expression(expr) == expr
    for bad in ("true) RETURN n", "n.a = 1 SET n.b = 2", "true WITH n", "", "x;"):
        with pytest.raises(ReadOnlyQueryError):
            enforce_cypher_filter_expression(bad)


def test_gremlin_filter_steps() -> None:
    assert enforce_gremlin_filter_steps(".has('a', 1)") == ".has('a', 1)"
    for bad in (".drop()", "has('a')", ".has('a').sideEffect(__.drop())", ""):
        with pytest.raises(ReadOnlyQueryError):
            enforce_gremlin_filter_steps(bad)


def test_cypher_top_level_tail() -> None:
    tail = cypher_top_level_tail("MATCH (n) RETURN n ORDER BY n.a LIMIT 3")
    assert tail == {"ORDER", "BY", "LIMIT"}
    assert cypher_top_level_tail("MATCH (n) WITH n LIMIT 3 RETURN n") == set()
    union = "MATCH (n) RETURN n.a AS a UNION MATCH (m) RETURN m.a AS a"
    assert "UNION" in cypher_top_level_tail(union)
