"""CouchDB connector behaviour against an in-memory fake server (httpx.MockTransport)."""

from __future__ import annotations

import json
from typing import Any

import httpx
import pytest
from datalic_db_core.read_only import ReadOnlyViolationError
from datalic_db_core import (
    ANALYZE_COLUMN_PARAMS,
    DatabaseConnector,
    SupportsAnalyzeColumn,
    SupportsExplain,
    SupportsIndexes,
    SupportsRowCount,
    SupportsRowRead,
    SupportsSample,
    SupportsTableStats,
)
from datalic_db_core.read_guard import ReadOnlyQueryError

from datalic_couchdb import CAPABILITIES, CouchDBConnector
from datalic_couchdb.connector import envelope_from_values, json_type_name

DOCS = [
    {"_id": "a1", "_rev": "1-x", "n": 3, "status": "open", "addr": {"city": "X"}},
    {"_id": "a2", "_rev": "1-x", "n": 7, "status": "closed"},
    {"_id": "a3", "_rev": "1-x", "n": "seven", "status": "open", "extra": None},
]


class FakeCouch:
    """Minimal CouchDB: records every request, answers the endpoints the driver uses."""

    def __init__(self) -> None:
        self.requests: list[tuple[str, str, Any]] = []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content) if request.content else None
        path = request.url.path
        self.requests.append((request.method, path, body))
        if path == "/":
            return httpx.Response(200, json={"couchdb": "Welcome", "version": "3.4.2",
                                             "vendor": {"name": "The Apache Software Foundation"}})
        if path == "/_all_dbs":
            return httpx.Response(200, json=["_replicator", "_users", "items", "logs"])
        if path == "/items" and request.method == "GET":
            return httpx.Response(200, json={"db_name": "items", "doc_count": 4, "doc_del_count": 1,
                                             "sizes": {"file": 2048, "active": 1000, "external": 900}})
        if path == "/logs":
            return httpx.Response(200, json={"doc_count": 2, "sizes": {"file": 1024}})
        if path == "/items/_design_docs":
            return httpx.Response(200, json={"rows": [{"id": "_design/stats"}]})
        if path == "/items/_find":
            docs = list(DOCS)
            if body.get("fields"):
                docs = [{k: d[k] for k in body["fields"] if k in d} for d in docs]
            docs = docs[body.get("skip", 0): body.get("skip", 0) + body["limit"]]
            return httpx.Response(200, json={"docs": docs, "bookmark": "bm-1"})
        if path == "/items/_index":
            return httpx.Response(200, json={"indexes": [
                {"ddoc": None, "name": "_all_docs", "type": "special", "def": {"fields": [{"_id": "asc"}]}},
                {"ddoc": "_design/i", "name": "by_n", "type": "json", "def": {"fields": [{"n": "asc"}]}},
            ]})
        if path == "/items/_explain":
            return httpx.Response(200, json={"index": {"name": "by_n"}})
        if path == "/items/_design/stats/_view/by_status":
            return httpx.Response(200, json={"rows": [{"key": "open", "value": 2},
                                                      {"key": "closed", "value": 1}]})
        if path == "/missing/_find":
            return httpx.Response(404, json={"error": "not_found", "reason": "Database does not exist."})
        return httpx.Response(500, json={"error": "unexpected", "reason": path})


@pytest.fixture
def fake() -> FakeCouch:
    return FakeCouch()


@pytest.fixture
def conn(fake: FakeCouch) -> CouchDBConnector:
    return CouchDBConnector({"url": "http://couch:5984", "username": "u", "password": "p"},
                            transport=httpx.MockTransport(fake))


def test_protocols_and_capabilities(conn):
    assert isinstance(conn, DatabaseConnector)
    for proto in (SupportsAnalyzeColumn, SupportsExplain, SupportsIndexes, SupportsRowCount,
                  SupportsRowRead, SupportsSample, SupportsTableStats):
        assert isinstance(conn, proto)
    assert CAPABILITIES.write is False
    assert conn.OBJECT_REF_LEVELS == 1
    assert "selector" in conn.authoring_guidance


def test_analyze_column_accepts_every_shared_keyword():
    import inspect
    params = inspect.signature(CouchDBConnector.analyze_column).parameters
    for name in ANALYZE_COLUMN_PARAMS:
        assert name in params


async def test_connect_and_version(conn, fake):
    assert await conn.test_connection() is True
    assert await conn.get_version() == "CouchDB 3.4.2"
    await conn.disconnect()


async def test_test_connection_false_on_non_couch_server():
    def handler(request):
        return httpx.Response(200, json={"hello": "world"})
    c = CouchDBConnector({"url": "http://x"}, transport=httpx.MockTransport(handler))
    assert await c.test_connection() is False


async def test_list_tables_hides_system_databases(conn):
    tables = await conn.list_tables()
    assert [t["name"] for t in tables] == ["items", "logs"]
    assert tables[0] == {"name": "items", "schema": None, "fully_qualified": "items"}


async def test_describe_table_infers_fields_and_mixed_types(conn):
    schema = await conn.describe_table("items")
    cols = {c.name: c for c in schema.columns}
    assert schema.columns[0].name == "_id" and schema.columns[0].primary_key
    assert "_rev" not in cols
    assert cols["n"].native_type == "mixed"
    assert cols["status"].native_type == "string"
    assert cols["addr.city"].native_type == "string"
    assert cols["addr"].nullable is True  # missing in two of three docs
    assert schema.row_count == 3  # doc_count minus one design doc


async def test_execute_mango_applies_cap_offset_sort_and_bookmark(conn, fake):
    resp = await conn.execute(
        {"database": "items", "selector": {"status": "open"}, "limit": 5000},
        max_rows=2, order_by="n", order_dir="desc", offset=1, cursor="prev",
    )
    method, path, body = fake.requests[-1]
    assert (method, path) == ("POST", "/items/_find")
    assert body["limit"] == 2 and body["skip"] == 1
    assert body["sort"] == [{"n": "desc"}] and body["bookmark"] == "prev"
    assert "database" not in body
    assert resp.query_type == "mango"
    assert resp.row_count == 2 and resp.truncated is True and resp.next_cursor == "bm-1"
    assert "_rev" not in resp.columns


async def test_execute_unions_heterogeneous_document_keys(conn):
    resp = await conn.execute({"database": "items", "selector": {}})
    assert set(resp.columns) == {"_id", "n", "status", "addr", "extra"}
    assert resp.rows[1]["addr"] is None


async def test_execute_view_read(conn, fake):
    resp = await conn.execute(json.dumps(
        {"database": "items", "view": "stats/by_status", "params": {"group": True}}))
    method, path, body = fake.requests[-1]
    assert path == "/items/_design/stats/_view/by_status" and method == "POST"
    assert body["group"] is True and body["limit"] == 1000
    assert resp.columns == ["key", "value"]
    assert resp.rows[0] == {"key": "open", "value": 2}


async def test_execute_view_refuses_column_sort(conn):
    with pytest.raises(ValueError, match="ordered by its key"):
        await conn.execute({"database": "items", "view": "s/v"}, order_by="n")


async def test_execute_uses_default_database(fake):
    c = CouchDBConnector({"url": "http://couch", "database": "items"},
                         transport=httpx.MockTransport(fake))
    resp = await c.execute({"selector": {}})
    assert resp.row_count == 3


async def test_execute_refuses_writes_before_any_request(conn, fake):
    for bad in ({"database": "items", "docs": [{"a": 1}]},
                {"database": "items", "selector": {"$where": "1"}},
                {"database": "_users", "selector": {}}):
        with pytest.raises(ReadOnlyQueryError):
            await conn.execute(bad)
    assert fake.requests == []


async def test_execute_rejects_bad_sort_direction_and_bad_json(conn):
    with pytest.raises(ValueError, match="sort direction"):
        await conn.execute({"database": "items", "selector": {}}, order_dir="sideways")
    with pytest.raises(ValueError, match="JSON object"):
        await conn.execute("db.items.find()")


async def test_server_error_is_surfaced(conn):
    with pytest.raises(Exception, match="Database does not exist"):
        await conn.execute({"database": "missing", "selector": {}})


async def test_read_rows_and_sample(conn, fake):
    resp = await conn.read_rows("items", limit=2, offset=1, order_by="n", order_dir="desc")
    body = fake.requests[-1][2]
    assert body["sort"] == [{"n": "desc"}] and body["skip"] == 1 and body["limit"] == 2
    assert resp.row_count == 2
    sample = await conn.sample("items", 1)
    assert fake.requests[-1][2]["sort"] == [{"_id": "asc"}]
    assert sample.row_count == 1


async def test_count_rows_excludes_design_documents(conn):
    assert await conn.count_rows("items") == 3


async def test_analyze_column_numeric_and_where_clause(conn, fake):
    env = await conn.analyze_column("items", "n", where_clause='{"status": "open"}', top_n=5,
                                    schema="ignored")
    body = fake.requests[-1][2]
    assert body["fields"] == ["_id", "n"]
    assert body["selector"]["$and"][1] == {"status": "open"}
    assert set(env) == {
        "row_count", "non_null_count", "null_count", "null_rate", "distinct_count",
        "cardinality_ratio", "min", "max", "mean", "stddev", "top_values",
        "top_values_skipped_reason", "inferred_type", "schema_type",
    }
    assert env["row_count"] == 3 and env["inferred_type"] == "numeric"
    assert env["min"] == 3 and env["max"] == 7 and env["mean"] == 5.0


async def test_analyze_column_guards_where_clause_and_inputs(conn, fake):
    with pytest.raises(ReadOnlyQueryError):
        await conn.analyze_column("items", "n", where_clause='{"$where": "1"}')
    with pytest.raises(ValueError, match="JSON Mango selector"):
        await conn.analyze_column("items", "n", where_clause="status = 'open'")
    with pytest.raises(ValueError, match="top_n"):
        await conn.analyze_column("items", "n", top_n=0)
    with pytest.raises(ValueError, match="field path"):
        await conn.analyze_column("items", "$n")
    with pytest.raises(ReadOnlyQueryError):
        await conn.analyze_column("_users", "name")
    assert fake.requests == []


async def test_analyze_column_pages_by_bookmark_up_to_cap(fake):
    c = CouchDBConnector({"url": "http://couch", "analyze_max_docs": 2},
                         transport=httpx.MockTransport(fake))
    env = await c.analyze_column("items", "status")
    assert env["row_count"] == 2
    assert fake.requests[-1][2]["limit"] == 2


def test_envelope_rules():
    env = envelope_from_values(["a", "b", None, "a"], top_n=5)
    assert env["null_count"] == 1 and env["distinct_count"] == 2
    assert env["top_values"][0] == {"value": "a", "count": 2}
    assert env["min"] == "a" and env["max"] == "b" and env["inferred_type"] == "string"
    empty = envelope_from_values([None, None], top_n=5)
    assert empty["top_values"] is None and empty["inferred_type"] == "unknown"
    wide = envelope_from_values(list(range(100)), top_n=2)
    assert "high cardinality" in wide["top_values_skipped_reason"]
    assert wide["stddev"] is not None
    flags = envelope_from_values([True, False, True], top_n=5)
    assert flags["inferred_type"] == "boolean"  # bool is not numeric


def test_json_type_name_checks_bool_before_int():
    assert json_type_name(True) == "boolean"
    assert json_type_name(1) == "integer"
    assert json_type_name(1.5) == "double"
    with pytest.raises(ValueError):
        json_type_name(object())


async def test_stats_indexes_and_explain(conn, fake):
    stats = await conn.get_database_stats()
    assert stats.table_count == 2 and stats.total_size_bytes == 3072
    assert stats.database_name == "couch:5984"
    ts = await conn.get_table_stats("items")
    assert ts.row_count == 4 and ts.extra["doc_del_count"] == 1
    idx = await conn.get_indexes("items")
    assert idx[0].primary is True and idx[1].columns == ["n"]
    plan = await conn.explain({"database": "items", "selector": {"n": {"$gt": 1}}})
    assert plan.plan_json == {"index": {"name": "by_n"}}
    with pytest.raises(ValueError):
        await conn.explain({"database": "items", "view": "s/v"})


async def test_enforce_read_only_raises_access_control_error(conn):
    conn.enforce_read_only({"database": "items", "selector": {}})
    with pytest.raises(ReadOnlyViolationError):
        conn.enforce_read_only({"database": "items", "docs": []})
    with pytest.raises(PermissionError):
        conn.enforce_read_only("DELETE /items")


async def test_introspect_scope(conn):
    scope = await conn.introspect_scope()
    assert scope["databases"][0]["table_count"] == 2
    assert {o["name"] for o in scope["objects"]} == {"items", "logs"}
    assert all(o["is_writable_target"] is False for o in scope["objects"])


def test_classify_result_columns_delegates_to_default(conn):
    roles = conn.classify_result_columns(["key", "value"], [["open", 2], ["closed", 1]])
    assert len(roles) == 2


async def test_configured_databases_skip_admin_only_listing(fake):
    """CouchDB 3 restricts /_all_dbs to admins; a reader lists its configured databases."""
    c = CouchDBConnector({"url": "http://couch", "databases": ["logs", "items"]},
                         transport=httpx.MockTransport(fake))
    assert [t["name"] for t in await c.list_tables()] == ["items", "logs"]
    assert all(path != "/_all_dbs" for _, path, _ in fake.requests)
    bad = CouchDBConnector({"url": "http://couch", "databases": ["_users"]},
                           transport=httpx.MockTransport(fake))
    with pytest.raises(ReadOnlyQueryError):
        await bad.list_tables()
