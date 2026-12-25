"""Unit tests for the ArangoDB connector against a fake HTTP API (no server)."""

from __future__ import annotations

import json
from typing import Any, Callable

import httpx
import pytest
from datalic_db_core.read_only import ReadOnlyViolationError

from datalic_arangodb import CAPABILITIES, ArangoDBConnector
from datalic_db_core import (
    ANALYZE_COLUMN_PARAMS,
    DatabaseConnector,
    SupportsAnalyzeColumn,
    SupportsExplain,
    SupportsIndexes,
    SupportsQueryCount,
    SupportsRowCount,
    SupportsRowRead,
    SupportsSample,
    SupportsTableStats,
    DatabaseType,
    authoring_guidance,
)
from datalic_db_core.read_guard import ReadOnlyQueryError

CursorFn = Callable[[dict[str, Any]], dict[str, Any]]


class FakeArango:
    """Records requests and answers the handful of endpoints the connector uses."""

    def __init__(self, cursor: CursorFn | None = None) -> None:
        self.requests: list[httpx.Request] = []
        self.cursor_bodies: list[dict[str, Any]] = []
        self.cursor = cursor or (lambda body: {"result": [], "hasMore": False})

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        path = request.url.path
        if path.endswith("/_api/version"):
            return httpx.Response(200, json={"server": "arango", "version": "3.12.4"})
        if path.endswith("/_api/cursor") and request.method == "POST":
            body = json.loads(request.content)
            self.cursor_bodies.append(body)
            return httpx.Response(201, json={"error": False, **self.cursor(body)})
        if "/_api/cursor/" in path and request.method == "DELETE":
            return httpx.Response(202, json={"error": False})
        if path.endswith("/_api/collection"):
            return httpx.Response(200, json={"result": [
                {"name": "people", "type": 2, "isSystem": False},
                {"name": "knows", "type": 3, "isSystem": False},
                {"name": "_graphs", "type": 2, "isSystem": True},
            ]})
        if path.endswith("/count"):
            return httpx.Response(200, json={"count": 42})
        if path.endswith("/figures"):
            return httpx.Response(200, json={"count": 42, "figures": {
                "documentsSize": 2048, "indexes": {"count": 2, "size": 512}}})
        if path.endswith("/_api/gharial"):
            return httpx.Response(200, json={"graphs": [
                {"_key": "social", "edgeDefinitions": [{"collection": "knows"}]}]})
        if path.endswith("/_api/index"):
            return httpx.Response(200, json={"indexes": [
                {"id": "people/0", "name": "primary", "type": "primary",
                 "fields": ["_key"], "unique": True}]})
        if path.endswith("/_api/explain"):
            return httpx.Response(200, json={"plan": {"estimatedCost": 3.0,
                                                      "estimatedNrItems": 2}, "warnings": []})
        if path == "/_api/database/user":
            return httpx.Response(200, json={"result": ["_system", "demo"]})
        if path.endswith("/_api/broken"):
            return httpx.Response(400, json={"error": True, "errorMessage": "boom"})
        return httpx.Response(404, json={"error": True, "errorMessage": f"no route {path}"})


def make(fake: FakeArango, **config: Any) -> ArangoDBConnector:
    cfg = {"url": "http://arango.test:8529", "database": "demo",
           "username": "reader", "password": "pw", **config}
    return ArangoDBConnector(cfg, transport=httpx.MockTransport(fake))


# --- protocol / capability surface ---


def test_protocol_compliance() -> None:
    conn = ArangoDBConnector({"database": "demo"})
    for proto in (DatabaseConnector, SupportsSample, SupportsRowRead, SupportsRowCount,
                  SupportsQueryCount, SupportsAnalyzeColumn, SupportsExplain,
                  SupportsIndexes, SupportsTableStats):
        assert isinstance(conn, proto), proto


def test_analyze_column_accepts_every_protocol_keyword() -> None:
    import inspect
    params = inspect.signature(ArangoDBConnector.analyze_column).parameters
    for name in ANALYZE_COLUMN_PARAMS:
        assert name in params


def test_capabilities_are_read_only() -> None:
    assert CAPABILITIES.write is False
    assert CAPABILITIES.aggregation is True


def test_connector_carries_authoring_guidance() -> None:
    from datalic_arangodb.authoring import AUTHORING_GUIDANCE

    assert ArangoDBConnector.authoring_guidance == AUTHORING_GUIDANCE
    assert "AQL" in AUTHORING_GUIDANCE and "RETURN" in AUTHORING_GUIDANCE


@pytest.mark.skipif(
    "arangodb" not in {t.value for t in DatabaseType},
    reason="db-core DatabaseType has no ARANGODB member yet (shared change pending)",
)
def test_authoring_guidance_is_served_through_db_core() -> None:
    note = authoring_guidance("arangodb", ArangoDBConnector)
    assert note and "AQL" in note


# --- connection ---


async def test_connect_sends_basic_auth_and_test_connection() -> None:
    fake = FakeArango()
    conn = make(fake)
    assert await conn.test_connection() is True
    auth = fake.requests[0].headers["authorization"]
    assert auth.startswith("Basic ")
    assert fake.requests[0].url.path == "/_db/demo/_api/version"
    await conn.disconnect()


async def test_jwt_token_wins_over_basic() -> None:
    fake = FakeArango()
    conn = make(fake, token="abc")
    await conn.connect()
    assert fake.requests[0].headers["authorization"] == "bearer abc"


async def test_test_connection_false_on_failure() -> None:
    def boom(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("down")

    conn = ArangoDBConnector({"url": "http://x"}, transport=httpx.MockTransport(boom))
    assert await conn.test_connection() is False


# --- catalog ---


async def test_list_tables_skips_system_and_marks_edges() -> None:
    conn = make(FakeArango())
    tables = await conn.list_tables()
    assert [t["name"] for t in tables] == ["knows", "people"]
    assert tables[0]["type"] == "edge" and tables[1]["type"] == "document"
    assert tables[1]["fully_qualified"] == "demo.people"


async def test_describe_table_infers_fields_and_key() -> None:
    docs = [
        {"_key": "1", "_id": "people/1", "name": "a", "age": 30, "addr": {"city": "x"}},
        {"_key": "2", "_id": "people/2", "name": "b", "age": "old", "nick": None},
    ]
    fake = FakeArango(lambda body: {"result": docs})
    conn = make(fake)
    schema = await conn.describe_table("demo.people")
    cols = {c.name: c for c in schema.columns}
    assert schema.columns[0].name == "_key" and schema.columns[0].primary_key
    assert cols["age"].native_type == "mixed"
    assert cols["addr.city"].native_type == "string"
    assert cols["nick"].nullable is True
    assert schema.row_count == 42
    body = fake.cursor_bodies[0]
    assert body["bindVars"] == {"@c": "people", "n": 100}
    assert "@@c" in body["query"]


async def test_system_collections_are_refused() -> None:
    conn = make(FakeArango())
    with pytest.raises(ValueError):
        await conn.describe_table("_users")


# --- execute ---


async def test_execute_runs_guarded_query_and_flags_truncation() -> None:
    fake = FakeArango(lambda body: {"result": [{"a": 1}, {"a": 2}, {"a": 3}], "hasMore": True,
                                    "id": "77"})
    conn = make(fake)
    res = await conn.execute("FOR d IN people RETURN {a: d.a}", max_rows=2)
    assert res.rows == [{"a": 1}, {"a": 2}]
    assert res.truncated is True and res.query_type == "aql"
    assert fake.cursor_bodies[0]["batchSize"] == 3
    assert any(r.method == "DELETE" for r in fake.requests)


async def test_execute_scalar_results_become_value_column() -> None:
    conn = make(FakeArango(lambda body: {"result": [1, "x"]}))
    res = await conn.execute("RETURN 1")
    assert res.columns == ["value"] and res.rows == [{"value": 1}, {"value": "x"}]


async def test_execute_accepts_bindvars_payload() -> None:
    fake = FakeArango(lambda body: {"result": []})
    conn = make(fake)
    await conn.execute({"query": "FOR d IN @@c FILTER d.k == @v RETURN d",
                        "bindVars": {"@c": "people", "v": 1}})
    assert fake.cursor_bodies[0]["bindVars"] == {"@c": "people", "v": 1}


async def test_execute_json_string_payload() -> None:
    fake = FakeArango(lambda body: {"result": []})
    conn = make(fake)
    await conn.execute(json.dumps({"query": "RETURN @x", "bindVars": {"x": 1}}))
    assert fake.cursor_bodies[0]["bindVars"] == {"x": 1}


async def test_execute_refuses_write_before_sending() -> None:
    fake = FakeArango()
    conn = make(fake)
    with pytest.raises(ReadOnlyQueryError):
        await conn.execute("FOR d IN people REMOVE d IN people")
    assert fake.cursor_bodies == []


async def test_execute_paging_wraps_query_with_binds() -> None:
    fake = FakeArango(lambda body: {"result": []})
    conn = make(fake)
    await conn.execute("WITH people FOR v IN 1 OUTBOUND 'people/1' knows RETURN v",
                       max_rows=10, order_by="name.first", order_dir="desc", offset=20)
    body = fake.cursor_bodies[0]
    assert body["query"].startswith("WITH people FOR dl_row IN (FOR v IN 1 OUTBOUND")
    assert "SORT dl_row.@dlOb0.@dlOb1 DESC LIMIT @dlOff, @dlN" in body["query"]
    assert body["bindVars"] == {"dlOff": 20, "dlN": 11, "dlOb0": "name", "dlOb1": "first"}


async def test_execute_rejects_unknown_sort_direction() -> None:
    conn = make(FakeArango())
    with pytest.raises(ValueError):
        await conn.execute("FOR d IN c RETURN d", order_by="a", order_dir="sideways")


async def test_execute_rejects_unknown_payload_type() -> None:
    conn = make(FakeArango())
    with pytest.raises(ValueError):
        await conn.execute(["RETURN 1"])


async def test_server_error_surfaces() -> None:
    def bad(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/_api/cursor"):
            return httpx.Response(400, json={"error": True, "errorMessage": "syntax error"})
        return httpx.Response(200, json={"version": "3.12"})

    conn = ArangoDBConnector({"url": "http://x"}, transport=httpx.MockTransport(bad))
    with pytest.raises(RuntimeError, match="syntax error"):
        await conn.execute("RETURN 1")


async def test_count_query_wraps_in_length() -> None:
    fake = FakeArango(lambda body: {"result": [5]})
    conn = make(fake)
    assert await conn.count_query("FOR d IN c RETURN d") == 5
    assert fake.cursor_bodies[0]["query"] == "RETURN LENGTH((FOR d IN c RETURN d))"


async def test_sample_read_rows_count_rows() -> None:
    fake = FakeArango(lambda body: {"result": [{"_key": "1", "n": 1}]})
    conn = make(fake)
    s = await conn.sample("people", limit=3)
    assert s.row_count == 1 and "RAND()" in fake.cursor_bodies[0]["query"]
    r = await conn.read_rows("people", limit=5, offset=10, order_by="n", order_dir="desc")
    body = fake.cursor_bodies[1]
    assert "SORT d.@ob0 DESC LIMIT @off, @n" in body["query"]
    assert body["bindVars"] == {"ob0": "n", "@c": "people", "off": 10, "n": 5}
    assert r.rows == [{"_key": "1", "n": 1}]
    assert await conn.count_rows("people") == 42


# --- analyze_column ---


async def test_analyze_column_envelope_numeric() -> None:
    def cursor(body: dict[str, Any]) -> dict[str, Any]:
        return {"result": [{
            "core": {"row_count": 10, "non_null": 8, "mn": 1, "mx": 9, "avg": 4.5, "sd": 2.0},
            "dc": 5, "top": [{"value": 3, "count": 4}], "probe": 3, "ptype": "number",
        }]}

    fake = FakeArango(cursor)
    conn = make(fake)
    env = await conn.analyze_column("people", "stats.age", where_clause="d.active == true",
                                    top_n=5, schema="ignored")
    assert set(env) == {
        "row_count", "non_null_count", "null_count", "null_rate", "distinct_count",
        "cardinality_ratio", "min", "max", "mean", "stddev", "top_values",
        "top_values_skipped_reason", "inferred_type", "schema_type",
    }
    assert env["null_count"] == 2 and env["null_rate"] == 0.2
    assert env["inferred_type"] == "numeric" and env["mean"] == 4.5
    assert env["top_values"] == [{"value": 3, "count": 4}]
    body = fake.cursor_bodies[0]
    assert "FILTER (d.active == true)" in body["query"]
    assert body["bindVars"]["col0"] == "stats" and body["bindVars"]["col1"] == "age"


async def test_analyze_column_string_high_cardinality_and_empty() -> None:
    conn = make(FakeArango(lambda body: {"result": [{
        "core": {"row_count": 1000, "non_null": 1000, "mn": "a", "mx": "z", "avg": None},
        "dc": 900, "top": [], "probe": "a", "ptype": "string"}]}))
    env = await conn.analyze_column("people", "name", top_n=10)
    assert env["inferred_type"] == "string" and env["mean"] is None
    assert "high cardinality" in env["top_values_skipped_reason"]

    conn = make(FakeArango(lambda body: {"result": [{
        "core": {"row_count": 0, "non_null": 0}, "dc": 0, "top": [], "probe": None}]}))
    env = await conn.analyze_column("people", "name")
    assert env["top_values"] is None and env["inferred_type"] == "unknown"


@pytest.mark.parametrize("top_n", [0, 101, True])
async def test_analyze_column_rejects_bad_top_n(top_n: Any) -> None:
    conn = make(FakeArango())
    with pytest.raises(ValueError):
        await conn.analyze_column("people", "name", top_n=top_n)


async def test_analyze_column_refuses_injected_where() -> None:
    fake = FakeArango()
    conn = make(fake)
    with pytest.raises(ReadOnlyQueryError):
        await conn.analyze_column("people", "name",
                                  where_clause="true) LET x = (FOR y IN c REMOVE y IN c")
    assert fake.cursor_bodies == []


# --- metadata ---


async def test_metadata_endpoints() -> None:
    conn = make(FakeArango())
    assert await conn.get_version() == "ArangoDB 3.12.4"
    stats = await conn.get_database_stats()
    assert stats.table_count == 2 and stats.extra == {"edge_collections": 1, "graphs": 1}
    ts = await conn.get_table_stats("people")
    assert ts.row_count == 42 and ts.total_size_bytes == 2048 and ts.index_size_bytes == 512
    idx = await conn.get_indexes("people")
    assert idx[0].primary and idx[0].columns == ["_key"]
    plan = await conn.explain("FOR d IN people RETURN d")
    assert plan.estimated_cost == 3.0
    graphs = await conn.list_graphs()
    assert graphs[0]["name"] == "social"


async def test_explain_refuses_writes() -> None:
    conn = make(FakeArango())
    with pytest.raises(ReadOnlyQueryError):
        await conn.explain("INSERT {} INTO c")


async def test_introspect_scope() -> None:
    conn = make(FakeArango())
    scope = await conn.introspect_scope()
    assert scope["databases"] == [{"name": "demo", "schema_count": 1, "table_count": 2}]
    kinds = {o["name"]: o["object_type"] for o in scope["objects"]}
    assert kinds == {"knows": "edge_collection", "people": "collection", "social": "graph"}
    assert all(o["is_writable_target"] is False for o in scope["objects"])


def test_enforce_read_only_raises_violation() -> None:
    conn = ArangoDBConnector({})
    conn.enforce_read_only("FOR d IN c RETURN d")
    with pytest.raises(ReadOnlyViolationError):
        conn.enforce_read_only("FOR d IN c REMOVE d IN c")
    with pytest.raises(ReadOnlyViolationError):
        conn.enforce_read_only({"query": "INSERT {} INTO c"})


def test_classify_result_columns_delegates() -> None:
    conn = ArangoDBConnector({})
    roles = conn.classify_result_columns(["kind", "n"], [["a", 1]])
    assert len(roles) == 2
