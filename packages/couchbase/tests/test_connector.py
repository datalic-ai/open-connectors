"""Couchbase connector against fake query + management services (httpx.MockTransport)."""

from __future__ import annotations

import inspect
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
    SupportsQueryCount,
    SupportsRowCount,
    SupportsRowRead,
    SupportsSample,
    SupportsTableStats,
)
from datalic_db_core.read_guard import ReadOnlyQueryError

from datalic_couchbase import CAPABILITIES, CouchbaseConnector
from datalic_couchbase.connector import CouchbaseError, field_expr, quote_name, split_path

BUCKETS = [
    {"name": "demo", "basicStats": {"itemCount": 120, "diskUsed": 2048, "dataUsed": 1024}},
    {"name": "other", "basicStats": {"itemCount": 3, "diskUsed": 10, "dataUsed": 5}},
]
SCOPES = {
    "demo": {"scopes": [
        {"name": "_default", "collections": [{"name": "_default"}]},
        {"name": "inv", "collections": [{"name": "items"}, {"name": "events"}]},
        {"name": "_system", "collections": [{"name": "_mobile"}]},
    ]},
    "other": {"scopes": [{"name": "_default", "collections": [{"name": "_default"}]}]},
}


class FakeCouchbase:
    """Routes management GETs by path and query POSTs by first matching substring."""

    def __init__(self, rules: list[tuple[str, Any]] | None = None) -> None:
        self.rules = list(rules or [])
        self.statements: list[dict[str, Any]] = []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if request.method == "GET":
            if path == "/pools":
                return httpx.Response(200, json={"implementationVersion": "7.6.2-3721-community"})
            if path == "/pools/default/buckets":
                return httpx.Response(200, json=BUCKETS)
            for name, doc in SCOPES.items():
                if path == f"/pools/default/buckets/{name}/scopes":
                    return httpx.Response(200, json=doc)
            return httpx.Response(404, text="not found")
        body = json.loads(request.content)
        self.statements.append(body)
        stmt = body["statement"]
        if stmt == "SELECT RAW 1":
            return httpx.Response(200, json={"status": "success", "results": [1]})
        for needle, answer in self.rules:
            if needle in stmt:
                results = answer(body) if callable(answer) else answer
                return httpx.Response(200, json={"status": "success", "results": results})
        return httpx.Response(400, json={"status": "errors", "errors": [
            {"code": 3000, "msg": f"no fake rule for {stmt}"}]})


def _conn(rules=None, **config) -> tuple[CouchbaseConnector, FakeCouchbase]:
    fake = FakeCouchbase(rules)
    cfg = {"host": "fake", "username": "u", "password": "p", **config}
    return CouchbaseConnector(cfg, transport=httpx.MockTransport(fake)), fake


class TestProtocol:
    def test_protocols(self):
        c = CouchbaseConnector({})
        for proto in (DatabaseConnector, SupportsSample, SupportsRowRead, SupportsRowCount,
                      SupportsQueryCount, SupportsTableStats, SupportsAnalyzeColumn,
                      SupportsExplain, SupportsIndexes):
            assert isinstance(c, proto)

    def test_analyze_column_signature(self):
        params = inspect.signature(CouchbaseConnector.analyze_column).parameters
        for name in ANALYZE_COLUMN_PARAMS:
            assert name in params

    def test_capabilities_and_identity(self):
        assert CAPABILITIES.write is False and CAPABILITIES.indexes is True
        assert CouchbaseConnector.database_type == "couchbase"
        assert CouchbaseConnector.OBJECT_REF_LEVELS == 3


class TestPaths:
    def test_split_path(self):
        assert split_path("a.b.c") == ["a", "b", "c"]
        assert split_path("`a.b`.`s`.c") == ["a.b", "s", "c"]
        for bad in ("", "a..b", "`a", None):
            with pytest.raises(ValueError):
                split_path(bad)

    def test_quote_and_field(self):
        assert quote_name("x-y") == "`x-y`"
        with pytest.raises(ValueError):
            quote_name("a`b")
        assert field_expr("a.b") == "d.`a`.`b`"

    def test_keyspace_resolution(self):
        c = CouchbaseConnector({})
        assert c.keyspace("b.s.c") == ("b", "s", "c")
        assert c.keyspace("c", "b.s") == ("b", "s", "c")
        assert c.keyspace("c", "b") == ("b", "_default", "c")
        assert c.keyspace("bucketonly") == ("bucketonly", "_default", "_default")
        with pytest.raises(ValueError):
            c.keyspace("s.c")
        cb = CouchbaseConnector({"bucket": "demo", "scope": "inv"})
        assert cb.keyspace("items") == ("demo", "inv", "items")
        assert cb.keyspace("inv.items") == ("demo", "inv", "items")
        assert cb.keyspace_ref("items") == "`demo`.`inv`.`items`"


class TestCatalog:
    async def test_connect_and_test(self):
        c, fake = _conn()
        assert await c.test_connection() is True
        assert fake.statements[0]["readonly"] is True
        await c.disconnect()

    async def test_test_connection_false(self):
        def boom(request):
            raise httpx.ConnectError("refused")
        c = CouchbaseConnector({"host": "x"}, transport=httpx.MockTransport(boom))
        assert await c.test_connection() is False

    async def test_list_tables_skips_system_scope(self):
        c, _ = _conn()
        tables = await c.list_tables()
        fq = [t["fully_qualified"] for t in tables]
        assert "`demo`.`inv`.`items`" in fq
        assert not any("_system" in f for f in fq)
        assert {"name": "items", "schema": "demo.inv", "fully_qualified": "`demo`.`inv`.`items`"} in tables

    async def test_list_tables_respects_bucket(self):
        c, _ = _conn(bucket="other")
        assert [t["schema"] for t in await c.list_tables()] == ["other._default"]

    async def test_describe_table(self):
        docs = [
            {"k": "1", "doc": {"a": 1, "b": "x", "n": {"z": True}}},
            {"k": "2", "doc": {"a": "two", "b": None, "p": 3}},
            {"k": "3", "doc": {"p": 1.5}},
        ]
        c, _ = _conn([("AS doc FROM", docs), ("SELECT RAW COUNT(*)", [2])])
        schema = await c.describe_table("demo.inv.items")
        cols = {col.name: col for col in schema.columns}
        assert schema.columns[0].name == "_id" and schema.columns[0].primary_key
        assert cols["a"].native_type == "mixed(integer,string)"
        assert cols["b"].nullable is True
        assert cols["n.z"].data_type == "boolean"
        assert cols["n.z"].nullable is True
        assert cols["p"].native_type == "double" and cols["p"].data_type == "float"
        assert schema.row_count == 2
        assert schema.table_type == "COLLECTION"

    async def test_introspect_scope(self):
        c, _ = _conn()
        scope = await c.introspect_scope()
        demo = next(d for d in scope["databases"] if d["name"] == "demo")
        assert demo["schema_count"] == 2 and demo["table_count"] == 3
        assert all(o["is_writable_target"] is False for o in scope["objects"])


class TestExecute:
    async def test_wraps_select_with_cap_and_paging(self):
        c, fake = _conn([("SELECT RAW _q", [{"a": i} for i in range(4)])])
        resp = await c.execute("SELECT d.a FROM `demo`.`inv`.`items` AS d", max_rows=3,
                               order_by="a", order_dir="desc", offset=2)
        sent = fake.statements[-1]
        assert sent["statement"] == (
            "SELECT RAW _q FROM (SELECT d.a FROM `demo`.`inv`.`items` AS d) AS _q "
            "ORDER BY _q.`a` DESC LIMIT 4 OFFSET 2"
        )
        assert sent["readonly"] is True
        assert resp.row_count == 3 and resp.truncated is True
        assert resp.columns == ["a"] and resp.query_type == "n1ql"

    async def test_scalar_results_become_value_column(self):
        c, _ = _conn([("SELECT RAW _q", [1, 2])])
        resp = await c.execute("SELECT RAW 1")
        assert resp.rows == [{"value": 1}, {"value": 2}]

    async def test_named_args_forwarded(self):
        c, fake = _conn([("SELECT RAW _q", [])])
        await c.execute({"statement": "SELECT d.a FROM `b` AS d WHERE d.a = $v", "args": {"v": 3}})
        assert fake.statements[-1]["$v"] == 3

    async def test_bad_query_objects(self):
        c, _ = _conn()
        for bad in ({"sql": "SELECT 1"}, {"statement": "SELECT 1", "extra": 1}, ["SELECT 1"],
                    {"statement": "SELECT 1", "args": [1]}):
            with pytest.raises(ValueError):
                await c.execute(bad)

    async def test_infer_runs_unwrapped(self):
        c, fake = _conn([("INFER", [[{"properties": {}}]])])
        resp = await c.execute("INFER `demo`.`inv`.`items`")
        assert fake.statements[-1]["statement"] == "INFER `demo`.`inv`.`items`"
        assert resp.row_count == 1
        with pytest.raises(ValueError):
            await c.execute("INFER `demo`", offset=1)

    async def test_write_refused_before_network(self):
        c, fake = _conn()
        with pytest.raises(ReadOnlyQueryError):
            await c.execute("DELETE FROM `demo`")
        assert not any("DELETE" in s["statement"] for s in fake.statements)

    async def test_bad_direction(self):
        c, _ = _conn()
        with pytest.raises(ValueError):
            await c.execute("SELECT RAW 1", order_dir="up")

    async def test_server_errors_surface(self):
        c, _ = _conn()
        with pytest.raises(CouchbaseError, match="no fake rule"):
            await c.execute("SELECT d.* FROM `nope` AS d")

    async def test_count_query(self):
        c, fake = _conn([("SELECT RAW COUNT(*) FROM (", [17])])
        assert await c.count_query("SELECT d.a FROM `b` AS d") == 17
        with pytest.raises(ValueError):
            await c.count_query("INFER `b`")

    async def test_explain(self):
        c, fake = _conn([("EXPLAIN", [{"plan": {"#operator": "Sequence"}}])])
        plan = await c.explain("SELECT RAW 1")
        assert plan.plan_json == {"plan": {"#operator": "Sequence"}}
        assert fake.statements[-1]["statement"] == "EXPLAIN SELECT RAW 1"
        with pytest.raises(ValueError):
            await c.explain("SELECT RAW 1", analyze=True)

    async def test_sample_read_rows_count(self):
        c, fake = _conn([
            ("SELECT RAW COUNT(*)", [120]),
            ("ORDER BY", [{"_id": "k1", "a": 1}]),
            ("LIMIT 2", [{"_id": "k1", "a": 1}, {"_id": "k2", "b": 2}]),
        ])
        s = await c.sample("demo.inv.items", limit=2)
        assert s.columns == ["_id", "a", "b"]
        r = await c.read_rows("demo.inv.items", limit=1, offset=3, order_by="a.b", order_dir="desc")
        assert "ORDER BY d.`a`.`b` DESC LIMIT 1 OFFSET 3" in fake.statements[-1]["statement"]
        assert r.row_count == 1
        await c.read_rows("demo.inv.items", limit=1)
        assert "ORDER BY META(d).id ASC" in fake.statements[-1]["statement"]
        assert await c.count_rows("demo.inv.items") == 120


EXPECTED_KEYS = {
    "row_count", "non_null_count", "null_count", "null_rate", "distinct_count",
    "cardinality_ratio", "min", "max", "mean", "stddev", "top_values",
    "top_values_skipped_reason", "inferred_type", "schema_type",
}


def _analyze_rules(types, core, top):
    return [("GROUP BY TYPE(", types), ("COUNT(DISTINCT", core), ("AS `value`", top)]


class TestAnalyzeColumn:
    async def test_numeric(self):
        c, fake = _conn(_analyze_rules(
            [{"t": "number", "n": 9}],
            [{"row_count": 10, "non_null_count": 9, "distinct_count": 4, "min_val": 1,
              "max_val": 9, "avg_val": 5.0, "stddev_val": 2.5}],
            [{"value": 1, "count": 5}, {"value": 2, "count": 4}],
        ))
        env = await c.analyze_column("demo.inv.items", "price", where_clause="d.kind = 'a'", top_n=5)
        assert set(env) == EXPECTED_KEYS
        assert env["null_count"] == 1 and env["inferred_type"] == "numeric"
        assert env["mean"] == 5.0 and env["stddev"] == 2.5 and env["schema_type"] == "number"
        assert env["top_values"][0] == {"value": 1, "count": 5}
        assert all("(d.kind = 'a')" in s["statement"] for s in fake.statements[1:])
        assert all(s["readonly"] is True for s in fake.statements)

    async def test_mixed_types_no_mean(self):
        c, _ = _conn(_analyze_rules(
            [{"t": "number", "n": 1}, {"t": "string", "n": 1}],
            [{"row_count": 3, "non_null_count": 2, "distinct_count": 2, "min_val": 1,
              "max_val": "a", "avg_val": 1.0, "stddev_val": None}],
            [{"value": 1, "count": 1}, {"value": "a", "count": 1}],
        ))
        env = await c.analyze_column("demo.inv.items", "v")
        assert env["schema_type"] == "mixed(number,string)"
        assert env["inferred_type"] == "other" and env["mean"] is None

    async def test_empty_field(self):
        c, _ = _conn(_analyze_rules(
            [], [{"row_count": 5, "non_null_count": 0, "distinct_count": 0}], [],
        ))
        env = await c.analyze_column("demo.inv.items", "ghost")
        assert env["inferred_type"] == "unknown"
        assert env["top_values"] is None and env["top_values_skipped_reason"]

    async def test_high_cardinality(self):
        c, _ = _conn(_analyze_rules(
            [{"t": "string", "n": 500}],
            [{"row_count": 500, "non_null_count": 500, "distinct_count": 500}],
            [{"value": "x", "count": 1}],
        ))
        env = await c.analyze_column("demo.inv.items", "s", top_n=10)
        assert "high cardinality" in env["top_values_skipped_reason"]

    async def test_where_write_refused(self):
        c, _ = _conn()
        with pytest.raises(ReadOnlyQueryError):
            await c.analyze_column("demo.inv.items", "a", where_clause="1=1) ; DELETE FROM `demo` --")

    @pytest.mark.parametrize("top_n", [0, 101, False])
    async def test_top_n_bounds(self, top_n):
        c, _ = _conn()
        with pytest.raises(ValueError):
            await c.analyze_column("demo.inv.items", "a", top_n=top_n)


class TestMetadata:
    async def test_version_and_stats(self):
        c, _ = _conn()
        assert await c.get_version() == "Couchbase 7.6.2-3721-community"
        stats = await c.get_database_stats()
        assert stats.table_count == 4
        assert stats.extra["item_count"] == 123
        assert stats.total_size_bytes == 2058

    async def test_table_stats_and_indexes(self):
        c, fake = _conn([
            ("SELECT RAW COUNT(*)", [12]),
            ("system:indexes", [{"name": "#primary", "index_key": [], "is_primary": True,
                                  "idx_using": "gsi"}]),
        ])
        ts = await c.get_table_stats("demo.inv.items")
        assert ts.row_count == 12 and ts.extra["scope"] == "inv"
        idx = await c.get_indexes("demo.inv.items")
        assert idx[0].primary is True
        assert fake.statements[-1]["$b"] == "demo"


class TestReadOnly:
    def test_enforce_read_only(self):
        c = CouchbaseConnector({})
        with pytest.raises(ReadOnlyViolationError):
            c.enforce_read_only("UPSERT INTO `b` VALUES ('k', 1)")
        with pytest.raises(ReadOnlyViolationError):
            c.enforce_read_only({"statement": "DROP INDEX ix ON `b`"})
        c.enforce_read_only("SELECT RAW 1")

    def test_classify(self):
        assert len(CouchbaseConnector({}).classify_result_columns(["k", "n"], [["a", 1]])) == 2


def test_no_network_at_construction():
    c = CouchbaseConnector({"host": "nowhere.invalid"})
    assert c._query is None and c._mgmt is None
