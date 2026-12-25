"""RavenDB connector behaviour against a fake HTTP server (httpx.MockTransport)."""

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
    SupportsQueryCount,
    SupportsRowCount,
    SupportsRowRead,
    SupportsSample,
    SupportsTableStats,
)
from datalic_db_core.read_guard import ReadOnlyQueryError

from datalic_ravendb import CAPABILITIES, RavenDBConnector
from datalic_ravendb.connector import (
    compose_rql,
    envelope_from_counts,
    json_type_name,
    quote_collection,
)
from datalic_ravendb.read_guard import enforce_read_only_rql

DOCS = [
    {"Name": "a", "Freight": 3, "ShipTo": {"City": "X"},
     "@metadata": {"@id": "orders/1", "@collection": "Orders", "@change-vector": "A:1"}},
    {"Name": "b", "Freight": 7.5, "@metadata": {"@id": "orders/2", "@collection": "Orders"}},
    {"Name": "c", "Freight": "n/a", "Extra": None, "@metadata": {"@id": "orders/3"}},
]


class FakeRaven:
    """Records requests; answers the endpoints the driver uses."""

    def __init__(self, groups: list[dict] | None = None, total_groups: int | None = None) -> None:
        self.requests: list[tuple[str, str, Any]] = []
        self.groups = groups if groups is not None else [
            {"v": "x", "n": 2}, {"v": "y", "n": 1}]
        self.total_groups = total_groups

    def __call__(self, request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content) if request.content else None
        path = request.url.path
        self.requests.append((request.method, path, body))
        if path == "/databases/shop/collections/stats":
            return httpx.Response(200, json={"CountOfDocuments": 6, "Collections": {
                "Orders": 3, "Products": 2, "@hilo": 1}})
        if path == "/databases/shop/queries":
            q = body["Query"]
            if "group by" in q:
                return httpx.Response(200, json={
                    "Results": self.groups,
                    "TotalResults": self.total_groups or len(self.groups)})
            if " as v " in q:
                return httpx.Response(200, json={"Results": [{"v": 1}, {"v": 1}, {"v": None}],
                                                 "TotalResults": 3})
            if "limit 0" in q:
                return httpx.Response(200, json={"Results": [], "TotalResults": 42})
            if "Missing" in q:
                return httpx.Response(500, json={"Message": "Collection Missing not found"})
            return httpx.Response(200, json={"Results": DOCS, "TotalResults": 30})
        if path == "/build/version":
            return httpx.Response(200, json={"FullVersion": "6.2.1", "ProductVersion": "6.2"})
        if path == "/databases/shop/stats":
            return httpx.Response(200, json={"CountOfDocuments": 6, "CountOfIndexes": 2,
                                             "SizeOnDisk": {"HumaneSize": "1 MB",
                                                            "SizeInBytes": 1048576}})
        return httpx.Response(404, json={"Message": f"no route {path}"})


@pytest.fixture
def fake() -> FakeRaven:
    return FakeRaven()


def _conn(fake: FakeRaven) -> RavenDBConnector:
    return RavenDBConnector({"url": "http://raven:8080", "database": "shop"},
                            transport=httpx.MockTransport(fake))


@pytest.fixture
def conn(fake) -> RavenDBConnector:
    return _conn(fake)


def _last_rql(fake: FakeRaven) -> str:
    return [b for m, p, b in fake.requests if p.endswith("/queries")][-1]["Query"]


def test_protocols_and_capabilities(conn):
    assert isinstance(conn, DatabaseConnector)
    for proto in (SupportsAnalyzeColumn, SupportsQueryCount, SupportsRowCount,
                  SupportsRowRead, SupportsSample, SupportsTableStats):
        assert isinstance(conn, proto)
    assert CAPABILITIES.write is False
    assert conn.OBJECT_REF_LEVELS == 2
    params = inspect.signature(RavenDBConnector.analyze_column).parameters
    assert all(name in params for name in ANALYZE_COLUMN_PARAMS)


def test_database_name_is_required_and_validated():
    for bad in ("", "../x", "a b", None):
        with pytest.raises(ValueError):
            RavenDBConnector({"database": bad})


async def test_connection_and_version(conn):
    assert await conn.test_connection() is True
    assert await conn.get_version() == "RavenDB 6.2.1"


async def test_test_connection_false_when_database_missing():
    c = RavenDBConnector({"url": "http://raven", "database": "nope"},
                         transport=httpx.MockTransport(FakeRaven()))
    assert await c.test_connection() is False


async def test_list_tables_hides_system_collections(conn):
    tables = await conn.list_tables()
    assert [t["name"] for t in tables] == ["Orders", "Products"]
    assert tables[0] == {"name": "Orders", "schema": "shop", "fully_qualified": "Orders"}


async def test_describe_table(conn, fake):
    schema = await conn.describe_table("Orders")
    assert _last_rql(fake) == "from 'Orders' limit 100"
    cols = {c.name: c for c in schema.columns}
    assert schema.columns[0].name == "@id" and schema.columns[0].primary_key
    assert cols["Freight"].native_type == "mixed"
    assert cols["ShipTo.City"].native_type == "string"
    assert "@metadata" not in cols
    assert schema.row_count == 3


async def test_execute_appends_page_window_and_sort(conn, fake):
    resp = await conn.execute("from Orders where Freight > 1 select Name",
                              max_rows=2, offset=4, order_by="Freight", order_dir="desc")
    assert _last_rql(fake) == (
        "from Orders where Freight > 1 order by Freight as alphanumeric desc select Name "
        "limit 2 offset 4")
    assert resp.query_type == "rql"
    assert resp.row_count == 2 and resp.truncated is True and resp.total_row_count == 30
    assert resp.columns[0] == "@id" and resp.rows[0]["@id"] == "orders/1"


async def test_execute_with_parameters_payload(conn, fake):
    await conn.execute({"query": "from Orders where id() = $id", "parameters": {"id": "orders/1"}})
    body = [b for m, p, b in fake.requests if p.endswith("/queries")][-1]
    assert body["QueryParameters"] == {"id": "orders/1"}
    with pytest.raises(ReadOnlyQueryError):
        await conn.execute({"query": "from Orders", "Query": "x"})


async def test_execute_respects_own_limit(conn, fake):
    resp = await conn.execute("from Orders limit 2", max_rows=1)
    assert _last_rql(fake) == "from Orders limit 2"
    assert resp.row_count == 1
    with pytest.raises(ValueError, match="own limit"):
        await conn.execute("from Orders limit 2", offset=5)
    with pytest.raises(ValueError, match="already has an 'order by'"):
        await conn.execute("from Orders order by Name", order_by="Freight")
    with pytest.raises(ValueError, match="sort direction"):
        await conn.execute("from Orders", order_dir="up")
    with pytest.raises(ValueError, match="field path"):
        await conn.execute("from Orders", order_by="Name; drop")


async def test_writes_never_reach_the_server(conn, fake):
    for bad in ("from Orders update { this.a = 1 }",
                "declare function f(){} from Orders",
                "from Orders as o select { a: 1 }"):
        with pytest.raises(ReadOnlyQueryError):
            await conn.execute(bad)
        with pytest.raises(ReadOnlyViolationError):
            conn.enforce_read_only(bad)
    assert fake.requests == []
    conn.enforce_read_only("from Orders")


async def test_server_error_is_surfaced(conn):
    with pytest.raises(Exception, match="Collection Missing not found"):
        await conn.execute("from Missing")


async def test_read_rows_sample_and_counts(conn, fake):
    await conn.read_rows("Orders", limit=10, offset=20, order_by="Name", order_dir="desc")
    assert _last_rql(fake) == "from 'Orders' order by Name as alphanumeric desc limit 10 offset 20"
    await conn.sample("Orders", 3)
    assert _last_rql(fake) == "from 'Orders' order by id() limit 3"
    assert await conn.count_rows("Orders") == 3
    assert await conn.count_rows("Nope") == 0
    assert await conn.count_query("from Orders where Freight > 1") == 42
    assert _last_rql(fake) == "from Orders where Freight > 1 limit 0"
    assert await conn.count_query("from Orders limit 2") == 3


async def test_analyze_column_group_by(conn, fake):
    env = await conn.analyze_column("Orders", "ShipTo.City", top_n=5, schema="ignored")
    assert _last_rql(fake) == (
        "from 'Orders' group by ShipTo.City select key() as v, count() as n limit 10000")
    assert env["row_count"] == 3 and env["non_null_count"] == 3
    assert env["distinct_count"] == 2
    assert env["top_values"][0] == {"value": "x", "count": 2}
    assert set(env) == {
        "row_count", "non_null_count", "null_count", "null_rate", "distinct_count",
        "cardinality_ratio", "min", "max", "mean", "stddev", "top_values",
        "top_values_skipped_reason", "inferred_type", "schema_type",
    }


async def test_analyze_column_counts_missing_as_null_and_numeric_stats():
    fake = FakeRaven(groups=[{"v": 2, "n": 1}, {"v": 4, "n": 1}, {"v": None, "n": 1}])
    env = await _conn(fake).analyze_column("Orders", "Freight")
    assert env["null_count"] == 1 and env["inferred_type"] == "numeric"
    assert env["mean"] == 3.0 and env["min"] == 2 and env["max"] == 4


async def test_analyze_column_truncated_groups():
    fake = FakeRaven(groups=[{"v": "x", "n": 1}], total_groups=50000)
    env = await _conn(fake).analyze_column("Orders", "Name")
    assert env["distinct_count"] == 50000
    assert "high cardinality" in env["top_values_skipped_reason"]


async def test_analyze_column_with_where_scans(conn, fake):
    env = await conn.analyze_column("Orders", "Freight", where_clause="Name = 'a'")
    assert _last_rql(fake) == (
        "from 'Orders' where (Name = 'a') select Freight as v limit 1000 offset 0")
    assert env["row_count"] == 3 and env["null_count"] == 1 and env["distinct_count"] == 1


async def test_analyze_column_input_validation(conn, fake):
    with pytest.raises(ReadOnlyQueryError):
        await conn.analyze_column("Orders", "Name", where_clause="1 = 1) update { }")
    with pytest.raises(ReadOnlyQueryError):
        await conn.analyze_column("Orders", "Name", where_clause="a = 1 limit 1")
    with pytest.raises(ValueError, match="top_n"):
        await conn.analyze_column("Orders", "Name", top_n=101)
    with pytest.raises(ValueError, match="field path"):
        await conn.analyze_column("Orders", "Name) select x")
    with pytest.raises(ValueError, match="system collection"):
        await conn.analyze_column("@hilo", "Max")
    assert fake.requests == []


async def test_stats_and_scope(conn):
    stats = await conn.get_database_stats()
    assert stats.table_count == 2 and stats.total_size_bytes == 1048576
    assert stats.version == "RavenDB 6.2.1" and stats.extra["indexes"] == 2
    assert (await conn.get_table_stats("Products")).row_count == 2
    scope = await conn.introspect_scope()
    assert scope["databases"][0] == {"name": "shop", "schema_count": 0, "table_count": 2}
    assert {o["name"] for o in scope["objects"]} == {"Orders", "Products"}


def test_quote_collection_escapes():
    assert quote_collection("Orders") == "'Orders'"
    assert quote_collection("It's") == "'It\\'s'"
    assert quote_collection("@all_docs") == "@all_docs"
    enforce_read_only_rql(f"from {quote_collection(chr(39) + ' update {')} limit 1")
    for bad in ("", "a\nb", None, "@hilo"):
        with pytest.raises(ValueError):
            quote_collection(bad)


def test_compose_rql_clause_order():
    stmt = enforce_read_only_rql("from O as o load o.C as c select c.Name include E")
    assert compose_rql(stmt, max_rows=5, order_by="o.Total") == (
        "from O as o order by o.Total as alphanumeric load o.C as c select c.Name include E limit 5")


def test_envelope_and_type_helpers():
    env = envelope_from_counts([(True, 2), (False, 1)], 4, top_n=5)
    assert env["inferred_type"] == "boolean" and env["null_count"] == 1
    empty = envelope_from_counts([], 0, top_n=5)
    assert empty["top_values"] is None and empty["inferred_type"] == "unknown"
    assert json_type_name(True) == "boolean" and json_type_name(1) == "integer"
    with pytest.raises(ValueError):
        json_type_name(object())


def test_classify_result_columns(conn):
    assert len(conn.classify_result_columns(["v", "n"], [["a", 1]])) == 2
