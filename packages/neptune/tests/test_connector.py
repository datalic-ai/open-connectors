"""Unit tests for the Neptune connector against a fake HTTP endpoint (no cluster)."""

from __future__ import annotations

import inspect
import json
from typing import Any, Callable
from urllib.parse import parse_qs

import httpx
import pytest
from datalic_db_core.read_only import ReadOnlyViolationError

from datalic_db_core import (
    ANALYZE_COLUMN_PARAMS,
    DatabaseConnector,
    SupportsAnalyzeColumn,
    SupportsRowCount,
    SupportsRowRead,
    SupportsSample,
    SupportsTableStats,
)
from datalic_db_core.read_guard import ReadOnlyQueryError
from datalic_neptune import CAPABILITIES, NeptuneConnector
from datalic_neptune.graphson import decode_graphson

Answer = Callable[[str], Any]


def gl(*items: Any) -> dict[str, Any]:
    return {"@type": "g:List", "@value": list(items)}


def gmap(**kv: Any) -> dict[str, Any]:
    flat: list[Any] = []
    for k, v in kv.items():
        flat += [k, v]
    return {"@type": "g:Map", "@value": flat}


def i64(v: int) -> dict[str, Any]:
    return {"@type": "g:Int64", "@value": v}


class FakeNeptune:
    """Answers /status, /openCypher and /gremlin from per-query callbacks."""

    def __init__(self, cypher: Answer | None = None, gremlin: Answer | None = None,
                 status: bool = True, summary: dict[str, Any] | None = None) -> None:
        self.cypher = cypher or (lambda q: [])
        self.gremlin = gremlin or (lambda q: gl())
        self.status = status
        self.summary = summary
        self.cypher_queries: list[str] = []
        self.gremlin_queries: list[str] = []
        self.requests: list[httpx.Request] = []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        path = request.url.path
        if path == "/status":
            if not self.status:
                return httpx.Response(404, json={"message": "no route"})
            return httpx.Response(200, json={"status": "healthy", "dbEngineVersion": "1.3.2.0"})
        if path == "/propertygraph/statistics/summary":
            if self.summary is None:
                return httpx.Response(400, json={"code": "StatisticsNotAvailableException"})
            return httpx.Response(200, json={"payload": {"graphSummary": self.summary}})
        if path == "/openCypher":
            form = parse_qs(request.content.decode())
            q = form["query"][0]
            self.cypher_queries.append(q)
            return httpx.Response(200, json={"results": self.cypher(q)})
        if path == "/gremlin":
            q = json.loads(request.content)["gremlin"]
            self.gremlin_queries.append(q)
            return httpx.Response(200, json={"status": {"code": 200},
                                             "result": {"data": self.gremlin(q)}})
        return httpx.Response(404, json={"message": "no route"})


def make(fake: FakeNeptune, **config: Any) -> NeptuneConnector:
    cfg = {"endpoint": "https://cluster.test:8182", **config}
    return NeptuneConnector(cfg, transport=httpx.MockTransport(fake))


# --- surface ---


def test_protocol_compliance() -> None:
    conn = NeptuneConnector({"endpoint": "https://x:8182"})
    for proto in (DatabaseConnector, SupportsSample, SupportsRowRead, SupportsRowCount,
                  SupportsAnalyzeColumn, SupportsTableStats):
        assert isinstance(conn, proto), proto
    params = inspect.signature(NeptuneConnector.analyze_column).parameters
    assert all(p in params for p in ANALYZE_COLUMN_PARAMS)
    assert CAPABILITIES.write is False


def test_unknown_language_rejected() -> None:
    with pytest.raises(ValueError):
        NeptuneConnector({"language": "sparql"})


def test_authoring_guidance_attribute() -> None:
    from datalic_neptune.authoring import AUTHORING_GUIDANCE

    assert NeptuneConnector.authoring_guidance == AUTHORING_GUIDANCE
    assert "openCypher" in AUTHORING_GUIDANCE and "Gremlin" in AUTHORING_GUIDANCE


# --- GraphSON ---


def test_graphson_decoding() -> None:
    vertex = {"@type": "g:Vertex", "@value": {
        "id": i64(1), "label": "person",
        "properties": {"name": [{"@type": "g:VertexProperty", "@value": {
            "id": i64(9), "label": "name", "value": "Ada"}}]}}}
    data = gl(
        gmap(a=i64(1), b={"@type": "g:Double", "@value": 1.5}),
        {"@type": "g:Map", "@value": [{"@type": "g:T", "@value": "id"}, i64(7)]},
        {"@type": "g:Date", "@value": 0},
        vertex,
        {"@type": "g:BulkSet", "@value": ["x", i64(2)]},
        {"@type": "g:Path", "@value": {"labels": gl(), "objects": gl("a", "b")}},
    )
    out = decode_graphson(data)
    assert out[0] == {"a": 1, "b": 1.5}
    assert out[1] == {"id": 7}
    assert out[2].startswith("1970-01-01T00:00:00")
    assert out[3] == {"id": 1, "label": "person", "properties": {"name": "Ada"}}
    assert out[4] == ["x", "x"]
    assert out[5] == {"labels": [], "objects": ["a", "b"]}
    assert decode_graphson({"plain": [1, 2]}) == {"plain": [1, 2]}


# --- connection ---


async def test_connect_uses_status_then_query_fallback() -> None:
    fake = FakeNeptune()
    conn = make(fake)
    assert await conn.test_connection() is True
    assert await conn.get_version() == "Neptune 1.3.2.0"

    fake = FakeNeptune(status=False, gremlin=lambda q: gl(i64(1)))
    conn = make(fake, language="gremlin")
    assert await conn.test_connection() is True
    assert fake.gremlin_queries == ["g.inject(1)", "g.inject(1)"]


async def test_test_connection_false_on_failure() -> None:
    def down(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("down")

    conn = NeptuneConnector({"endpoint": "https://x"}, transport=httpx.MockTransport(down))
    assert await conn.test_connection() is False


async def test_iam_auth_signs_requests() -> None:
    pytest.importorskip("botocore")
    fake = FakeNeptune()
    conn = make(fake, iam_auth=True, region="us-east-1", aws_access_key_id="AKIDEXAMPLE",
                aws_secret_access_key="secret")
    await conn.connect()
    auth = fake.requests[0].headers["authorization"]
    assert auth.startswith("AWS4-HMAC-SHA256") and "/neptune-db/aws4_request" in auth
    assert "x-amz-date" in fake.requests[0].headers


async def test_iam_auth_requires_region() -> None:
    pytest.importorskip("botocore")
    conn = make(FakeNeptune(), iam_auth=True, aws_access_key_id="A", aws_secret_access_key="s")
    with pytest.raises(ValueError, match="region"):
        await conn.connect()


# --- catalog ---


async def test_list_tables_from_summary() -> None:
    fake = FakeNeptune(summary={"nodeLabels": ["person", "city"], "edgeLabels": ["knows"],
                                "numNodes": 10, "numEdges": 4})
    conn = make(fake)
    tables = await conn.list_tables()
    assert tables == [
        {"name": "city", "schema": "node", "fully_qualified": "node:city"},
        {"name": "person", "schema": "node", "fully_qualified": "node:person"},
        {"name": "knows", "schema": "edge", "fully_qualified": "edge:knows"},
    ]
    assert await conn.list_tables(schema="edge") == [tables[2]]
    stats = await conn.get_database_stats()
    assert stats.extra["nodes"] == 10 and stats.table_count == 3


async def test_list_tables_query_fallback_cypher_and_gremlin() -> None:
    def cy(q: str) -> list[dict[str, Any]]:
        return [{"l": "person"}] if "labels(n)" in q else [{"t": "knows"}]

    conn = make(FakeNeptune(cypher=cy))
    assert [t["fully_qualified"] for t in await conn.list_tables()] == ["node:person", "edge:knows"]

    def gr(q: str) -> Any:
        return gl("person") if q.startswith("g.V()") else gl("knows")

    conn = make(FakeNeptune(gremlin=gr), language="gremlin")
    assert [t["fully_qualified"] for t in await conn.list_tables()] == ["node:person", "edge:knows"]


async def test_describe_table_cypher() -> None:
    def cy(q: str) -> list[dict[str, Any]]:
        if "count(n)" in q:
            return [{"c": 2}]
        return [{"id": "1", "props": {"name": "a", "age": 3}},
                {"id": "2", "props": {"name": "b", "age": "x"}}]

    fake = FakeNeptune(cypher=cy)
    conn = make(fake)
    schema = await conn.describe_table("node:person")
    cols = {c.name: c for c in schema.columns}
    assert schema.columns[0].name == "id" and schema.columns[0].primary_key
    assert cols["age"].native_type == "mixed" and schema.row_count == 2
    assert fake.cypher_queries[0].startswith("MATCH (n:`person`) RETURN id(n) AS id")


async def test_describe_edge_gremlin() -> None:
    def gr(q: str) -> Any:
        if q.endswith(".count()"):
            return gl(i64(1))
        return gl({"@type": "g:Map", "@value": [
            {"@type": "g:T", "@value": "id"}, i64(5),
            {"@type": "g:T", "@value": "label"}, "knows",
            {"@type": "g:Direction", "@value": "OUT"}, gmap(id=i64(1), label="person"),
            {"@type": "g:Direction", "@value": "IN"}, gmap(id=i64(2), label="person"),
            "since", i64(2019)]})

    fake = FakeNeptune(gremlin=gr, status=False)
    conn = make(fake, language="gremlin")
    schema = await conn.describe_table("knows", schema="edge")
    assert [c.name for c in schema.columns] == ["id", "outV", "inV", "since"]
    rows = (await conn.read_rows("edge:knows", limit=5)).rows
    assert rows == [{"id": 5, "outV": 1, "inV": 2, "since": 2019}]
    assert any(".order().by(T.id, Order.asc).range(0, 5).elementMap()" in q
               for q in fake.gremlin_queries)


@pytest.mark.parametrize("bad", ["", "a`b", "node:", "x\ny"])
async def test_bad_labels_rejected(bad: str) -> None:
    conn = make(FakeNeptune())
    with pytest.raises(ValueError):
        await conn.count_rows(bad)


# --- execute ---


async def test_execute_cypher_appends_limit_and_flags_truncation() -> None:
    fake = FakeNeptune(cypher=lambda q: [{"a": 1}, {"a": 2}, {"a": 3}])
    conn = make(fake)
    res = await conn.execute("MATCH (n) RETURN n.a AS a", max_rows=2)
    assert fake.cypher_queries[-1] == "MATCH (n) RETURN n.a AS a LIMIT 3"
    assert res.rows == [{"a": 1}, {"a": 2}] and res.truncated and res.query_type == "opencypher"


async def test_execute_cypher_paging() -> None:
    fake = FakeNeptune(cypher=lambda q: [])
    conn = make(fake)
    await conn.execute("MATCH (n) RETURN n.a AS a;", max_rows=10, order_by="a",
                       order_dir="desc", offset=20)
    assert fake.cypher_queries[-1] == "MATCH (n) RETURN n.a AS a ORDER BY `a` DESC SKIP 20 LIMIT 11"
    await conn.execute("MATCH (n) RETURN n LIMIT 5", max_rows=10)
    assert fake.cypher_queries[-1] == "MATCH (n) RETURN n LIMIT 5"
    with pytest.raises(ValueError):
        await conn.execute("MATCH (n) RETURN n ORDER BY n.a", order_by="a")
    with pytest.raises(ValueError):
        await conn.execute("MATCH (n) RETURN n.a AS a UNION MATCH (m) RETURN m.a AS a", offset=5)


async def test_execute_gremlin_payload_and_paging() -> None:
    fake = FakeNeptune(gremlin=lambda q: gl(gmap(name="a", n=i64(2)), "scalar"))
    conn = make(fake)
    res = await conn.execute({"language": "gremlin", "query": "g.V().hasLabel('p').valueMap()"},
                             max_rows=5, order_by="name", offset=10)
    assert fake.gremlin_queries[-1] == (
        "g.V().hasLabel('p').valueMap().order().by('name', Order.asc).range(10, 16)")
    assert res.rows == [{"name": "a", "n": 2}, {"value": "scalar"}]
    assert res.columns == ["name", "n", "value"] and res.query_type == "gremlin"
    await conn.execute(json.dumps({"language": "gremlin", "query": "g.V().count().toList()"}))
    assert fake.gremlin_queries[-1] == "g.V().count().toList()"


async def test_execute_refuses_writes_before_sending() -> None:
    fake = FakeNeptune()
    conn = make(fake)
    with pytest.raises(ReadOnlyQueryError):
        await conn.execute("MATCH (n) DETACH DELETE n")
    with pytest.raises(ReadOnlyQueryError):
        await conn.execute({"language": "gremlin", "query": "g.V().drop()"})
    assert fake.cypher_queries == [] and fake.gremlin_queries == []


async def test_execute_rejects_bad_payloads() -> None:
    conn = make(FakeNeptune())
    with pytest.raises(ValueError):
        await conn.execute(["MATCH (n) RETURN n"])
    with pytest.raises(ValueError):
        await conn.execute({"language": "sparql", "query": "SELECT * {}"})
    with pytest.raises(ValueError):
        await conn.execute("MATCH (n) RETURN n", order_by="a", order_dir="up")


async def test_server_error_surfaces() -> None:
    def bad(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/openCypher":
            return httpx.Response(400, json={"code": "MalformedQueryException",
                                             "detailedMessage": "bad syntax"})
        return httpx.Response(200, json={"status": "healthy"})

    conn = NeptuneConnector({"endpoint": "https://x"}, transport=httpx.MockTransport(bad))
    with pytest.raises(RuntimeError, match="bad syntax"):
        await conn.execute("MATCH (n) RETURN n")


async def test_sample_and_count_cypher() -> None:
    fake = FakeNeptune(cypher=lambda q: [{"c": 4}] if "count(n)" in q else
                       [{"id": "1", "props": {"a": 1}}])
    conn = make(fake)
    s = await conn.sample("person", limit=3)
    assert s.rows == [{"id": "1", "a": 1}] and "ORDER BY rand()" in fake.cypher_queries[-1]
    assert await conn.count_rows("person") == 4
    assert (await conn.get_table_stats("person")).row_count == 4


# --- analyze_column ---

_ENVELOPE_KEYS = {
    "row_count", "non_null_count", "null_count", "null_rate", "distinct_count",
    "cardinality_ratio", "min", "max", "mean", "stddev", "top_values",
    "top_values_skipped_reason", "inferred_type", "schema_type",
}


async def test_analyze_column_cypher() -> None:
    def cy(q: str) -> list[dict[str, Any]]:
        if q.endswith("LIMIT 1"):
            return [{"v": 30}]
        if "ORDER BY c DESC" in q:
            return [{"value": 30, "c": 2}]
        return [{"row_count": 5, "non_null": 4, "dc": 3, "mn": 20, "mx": 40,
                 "mean": 30.0, "sd": 8.1}]

    fake = FakeNeptune(cypher=cy)
    conn = make(fake)
    env = await conn.analyze_column("person", "age", where_clause="n.team = 'blue'", top_n=5)
    assert set(env) == _ENVELOPE_KEYS
    assert env["null_count"] == 1 and env["mean"] == 30.0 and env["stddev"] == 8.1
    assert env["inferred_type"] == "numeric" and env["schema_type"] == "integer"
    assert env["top_values"] == [{"value": 30, "count": 2}]
    assert all("WHERE (n.team = 'blue')" in q for q in fake.cypher_queries)
    assert "stDev(v)" in fake.cypher_queries[1]


async def test_analyze_column_gremlin() -> None:
    def gr(q: str) -> Any:
        if q.endswith(".has('name').count()"):
            return gl(i64(3))
        if q.endswith(".count()") and ".values(" not in q:
            return gl(i64(4))
        if q.endswith(".dedup().count()"):
            return gl(i64(2))
        if q.endswith(".limit(1)"):
            return gl("Ada")
        if "groupCount" in q:
            return gl(gmap(value="Ada", count=i64(2)), gmap(value="Bo", count=i64(1)))
        if q.endswith(".min()"):
            return gl("Ada")
        if q.endswith(".max()"):
            return gl("Bo")
        raise AssertionError(q)

    fake = FakeNeptune(gremlin=gr)
    conn = make(fake, language="gremlin")
    env = await conn.analyze_column("node:person", "name", where_clause=".has('team', 'blue')")
    assert set(env) == _ENVELOPE_KEYS
    assert env["row_count"] == 4 and env["null_count"] == 1 and env["distinct_count"] == 2
    assert env["inferred_type"] == "string" and env["mean"] is None
    assert env["min"] == "Ada" and env["max"] == "Bo"
    assert env["top_values"] == [{"value": "Ada", "count": 2}, {"value": "Bo", "count": 1}]
    assert all(".has('team', 'blue')" in q for q in fake.gremlin_queries)


async def test_analyze_column_gremlin_numeric_stddev() -> None:
    def gr(q: str) -> Any:
        if q.endswith(".has('age').count()"):
            return gl(i64(3))
        if q.endswith("hasLabel('p').count()"):
            return gl(i64(3))
        if q.endswith(".dedup().count()"):
            return gl(i64(3))
        if q.endswith(".limit(1)"):
            return gl(i64(1))
        if "groupCount" in q:
            return gl()
        if q.endswith(".min()"):
            return gl(i64(1))
        if q.endswith(".max()"):
            return gl(i64(3))
        if "math(" in q:
            return gl({"@type": "g:Double", "@value": 14 / 3})
        if q.endswith(".mean()"):
            return gl({"@type": "g:Double", "@value": 2.0})
        raise AssertionError(q)

    conn = make(FakeNeptune(gremlin=gr), language="gremlin")
    env = await conn.analyze_column("p", "age")
    assert env["mean"] == 2.0 and env["stddev"] == pytest.approx(1.0)
    assert env["top_values"] == []


@pytest.mark.parametrize("top_n", [0, 101, True])
async def test_analyze_column_bad_top_n(top_n: Any) -> None:
    conn = make(FakeNeptune())
    with pytest.raises(ValueError):
        await conn.analyze_column("person", "age", top_n=top_n)


async def test_analyze_column_refuses_injected_filters() -> None:
    fake = FakeNeptune()
    conn = make(fake)
    with pytest.raises(ReadOnlyQueryError):
        await conn.analyze_column("person", "age", where_clause="true) DETACH DELETE n //")
    conn = make(fake, language="gremlin")
    with pytest.raises(ReadOnlyQueryError):
        await conn.analyze_column("person", "age", where_clause=".sideEffect(__.drop())")
    assert fake.cypher_queries == [] and fake.gremlin_queries == []


# --- misc ---


def test_enforce_read_only() -> None:
    conn = NeptuneConnector({"endpoint": "https://x"})
    conn.enforce_read_only("MATCH (n) RETURN n")
    conn.enforce_read_only({"language": "gremlin", "query": "g.V().count()"})
    with pytest.raises(ReadOnlyViolationError):
        conn.enforce_read_only("CREATE (n)")
    with pytest.raises(ReadOnlyViolationError):
        conn.enforce_read_only({"language": "gremlin", "query": "g.addV('x')"})


async def test_introspect_scope() -> None:
    conn = make(FakeNeptune(summary={"nodeLabels": ["p"], "edgeLabels": ["e"]}))
    scope = await conn.introspect_scope()
    assert scope["databases"] == [{"name": "cluster.test", "schema_count": 2, "table_count": 2}]
    assert {o["object_type"] for o in scope["objects"]} == {"node_label", "edge_label"}


def test_classify_result_columns() -> None:
    assert len(NeptuneConnector({}).classify_result_columns(["k", "n"], [["a", 1]])) == 2
