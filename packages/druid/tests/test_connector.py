"""DruidConnector against a fake Druid HTTP API (httpx.MockTransport).

The fake answers ``/status`` and ``/druid/v2/sql`` the way Druid does —
``resultFormat=array`` with a names header row and a SQL-types header row —
and records every request body so the tests can assert on what the
connector actually sent (query text, parameters, context).
"""

from __future__ import annotations

import json

import httpx
import pytest
from datalic_db_core.read_only import ReadOnlyViolationError

from datalic_druid import CAPABILITIES, DruidConnector, DruidQueryError


class FakeDruid:
    """Routes a SQL string to a canned (columns, types, rows) answer."""

    def __init__(self) -> None:
        self.bodies: list[dict] = []
        self.answers: list[tuple[str, list[str], list[str], list[list]]] = []
        self.status_code = 200

    def on(self, needle: str, columns: list[str], types: list[str], rows: list[list]) -> None:
        self.answers.append((needle, columns, types, rows))

    def handler(self, request: httpx.Request) -> httpx.Response:
        if request.url.path == "/status":
            return httpx.Response(200, json={"version": "31.0.0"})
        body = json.loads(request.content)
        self.bodies.append(body)
        if self.status_code != 200:
            return httpx.Response(self.status_code, json={
                "error": "Druid error", "errorMessage": "boom", "errorClass": "X",
            })
        for needle, cols, types, rows in self.answers:
            if needle in body["query"]:
                return httpx.Response(200, json=[cols, types, *rows])
        return httpx.Response(200, json=[["EXPR$0"], ["INTEGER"], [1]])


@pytest.fixture
def fake() -> FakeDruid:
    return FakeDruid()


@pytest.fixture
def conn(fake: FakeDruid) -> DruidConnector:
    return DruidConnector(
        {"host": "druid", "port": 8888, "user": "reader", "password": "pw"},
        transport=httpx.MockTransport(fake.handler),
    )


async def test_connect_reads_version_and_test_connection(conn, fake):
    assert await conn.test_connection() is True
    assert await conn.get_version() == "Apache Druid 31.0.0"


async def test_test_connection_false_when_server_errors(fake):
    def down(request: httpx.Request) -> httpx.Response:
        return httpx.Response(503, text="unavailable")

    c = DruidConnector({"host": "x"}, transport=httpx.MockTransport(down))
    assert await c.test_connection() is False


def test_unknown_scheme_is_refused():
    with pytest.raises(ValueError, match="unknown scheme"):
        DruidConnector({"scheme": "ftp"})


async def test_request_sends_array_format_headers_and_timeout_context(conn, fake):
    await conn.execute("SELECT 1")
    body = fake.bodies[-1]
    assert body["resultFormat"] == "array"
    assert body["header"] is True and body["sqlTypesHeader"] is True
    assert body["context"]["timeout"] == 120_000
    assert body["context"]["sqlOuterLimit"] == 1001


async def test_list_schemas_catalogs_tables_views(conn, fake):
    fake.on("CATALOG_NAME", ["c"], ["VARCHAR"], [["druid"]])
    fake.on("SCHEMA_NAME", ["s"], ["VARCHAR"], [["druid"], ["lookup"], ["sys"]])
    fake.on("TABLE_TYPE IN (?)", ["n", "t"], ["VARCHAR", "VARCHAR"], [["v1", "VIEW"]])
    fake.on("TABLE_TYPE IN (?, ?, ?)", ["n", "t"], ["VARCHAR", "VARCHAR"],
            [["wiki", "TABLE"], ["v1", "VIEW"]])
    assert await conn.list_catalogs() == ["druid"]
    assert await conn.list_schemas() == ["druid", "lookup", "sys"]
    tables = await conn.list_tables()
    assert tables[0] == {"name": "wiki", "schema": "druid", "table_type": "TABLE",
                         "fully_qualified": '"druid"."wiki"'}
    assert tables[1]["table_type"] == "VIEW"
    # Introspection binds schema as a parameter, never splices it.
    assert fake.bodies[-1]["parameters"][0] == {"type": "VARCHAR", "value": "druid"}
    views = await conn.list_views("view")
    assert views == [{"name": "v1", "schema": "view", "table_type": "VIEW",
                      "fully_qualified": '"view"."v1"'}]


async def test_describe_table_maps_types_and_segment_rowcount(conn, fake):
    fake.on("INFORMATION_SCHEMA.COLUMNS", ["n", "t", "nl"], ["VARCHAR"] * 3, [
        ["__time", "TIMESTAMP", "NO"], ["page", "VARCHAR", "YES"], ["added", "BIGINT", "NO"],
    ])
    fake.on("sys.segments", ["r", "b", "n", "last_end"], ["BIGINT"] * 4,
            [[24433, 2048, 1, "2016-06-28T00:00:00.000Z"]])
    s = await conn.describe_table("wiki")
    assert [c.name for c in s.columns] == ["__time", "page", "added"]
    assert s.columns[0].nullable is False and s.columns[0].description
    assert s.columns[2].native_type == "BIGINT"
    assert s.row_count == 24433 and s.total_size_bytes == 2048


async def test_describe_missing_table_raises(conn, fake):
    fake.on("INFORMATION_SCHEMA.COLUMNS", ["n", "t", "nl"], ["VARCHAR"] * 3, [])
    with pytest.raises(ValueError, match="table not found"):
        await conn.describe_table("nope")


async def test_execute_truncates_on_outer_limit(conn, fake):
    fake.on("FROM wiki", ["page"], ["VARCHAR"], [["a"], ["b"], ["c"]])
    r = await conn.execute("SELECT page FROM wiki", max_rows=2)
    assert r.rows == [{"page": "a"}, {"page": "b"}]
    assert r.truncated is True and r.database_type == "druid"
    assert fake.bodies[-1]["context"]["sqlOuterLimit"] == 3


async def test_execute_paging_wraps_with_limit_then_offset(conn, fake):
    await conn.execute("SELECT page FROM wiki;", max_rows=10, order_by="page",
                       order_dir="desc", offset=20)
    q = fake.bodies[-1]["query"]
    assert q == 'SELECT * FROM (SELECT page FROM wiki) ORDER BY "page" DESC LIMIT 11 OFFSET 20'


async def test_execute_rejects_bad_sort_direction(conn):
    with pytest.raises(ValueError, match="unknown sort direction"):
        await conn.execute("SELECT 1", order_by="a", order_dir="sideways")


@pytest.mark.parametrize("sql", [
    "INSERT INTO wiki SELECT * FROM wiki2 PARTITIONED BY DAY",
    "DELETE FROM wiki",
    "SELECT * FROM TABLE(EXTERN('{\"type\":\"http\"}', '{}', '[]'))",
    "SELECT 1; SELECT 2",
])
async def test_execute_refuses_writes_before_sending(conn, fake, sql):
    with pytest.raises(ReadOnlyViolationError):
        await conn.execute(sql)
    assert fake.bodies == []


async def test_druid_error_surfaces_message(conn, fake):
    fake.status_code = 400
    with pytest.raises(DruidQueryError, match="boom"):
        await conn.execute("SELECT 1")


async def test_explain_uses_plan_for_and_refuses_analyze(conn, fake):
    fake.on("EXPLAIN PLAN FOR", ["PLAN", "RESOURCES"], ["VARCHAR", "VARCHAR"],
            [['[{"query":{"queryType":"scan"}}]', "[]"]])
    r = await conn.explain("SELECT * FROM wiki")
    assert fake.bodies[-1]["query"] == "EXPLAIN PLAN FOR SELECT * FROM wiki"
    assert r.plan_json == {"plan": [{"query": {"queryType": "scan"}}]}
    with pytest.raises(ValueError, match="EXPLAIN ANALYZE"):
        await conn.explain("SELECT 1", analyze=True)
    with pytest.raises(ReadOnlyViolationError):
        await conn.explain("DELETE FROM wiki")


async def test_table_stats_non_datasource_schema_is_empty(conn, fake):
    s = await conn.get_table_stats("countries", schema="lookup")
    assert s.row_count is None and fake.bodies == []


async def test_database_stats(conn, fake):
    fake.on("TABLE_TYPE IN", ["n", "t"], ["VARCHAR", "VARCHAR"], [["wiki", "TABLE"]])
    fake.on("SUM(\"size\") AS b FROM sys.segments WHERE is_active", ["b"], ["BIGINT"], [[4096]])
    st = await conn.get_database_stats()
    assert st.table_count == 1 and st.total_size_bytes == 4096 and "31.0.0" in st.version


async def test_sample_read_rows_count(conn, fake):
    fake.on("COUNT(*) AS c", ["c"], ["BIGINT"], [[42]])
    await conn.sample("wiki", limit=3)
    assert fake.bodies[-1]["query"] == 'SELECT * FROM "druid"."wiki" LIMIT 3'
    await conn.read_rows("wiki", limit=5, offset=10, order_by="__time", order_dir="desc")
    assert fake.bodies[-1]["query"] == (
        'SELECT * FROM "druid"."wiki" ORDER BY "__time" DESC LIMIT 5 OFFSET 10'
    )
    assert await conn.count_rows("wiki") == 42
    assert await conn.count_query("SELECT * FROM wiki;") == 42
    assert fake.bodies[-1]["query"] == "SELECT COUNT(*) AS c FROM (SELECT * FROM wiki) AS _c"
    with pytest.raises(ReadOnlyViolationError):
        await conn.count_query("DROP TABLE wiki")


async def test_analyze_column_accepts_schema_and_builds_envelope(conn, fake):
    fake.on("COLUMN_NAME AS column_name", ["column_name", "data_type"], ["VARCHAR"] * 2,
            [["added", "BIGINT"], ["page", "VARCHAR"]])
    fake.on("COUNT(*) AS row_count", ["row_count", "non_null_count", "distinct_count",
                                      "min_val", "max_val", "avg_val", "stddev_val"],
            ["BIGINT"] * 7, [[10, 9, 3, 1, 50, 12.5, None]])
    fake.on("AS value", ["value", "cnt"], ["VARCHAR", "BIGINT"], [["1", 5], ["50", 4]])
    env = await conn.analyze_column(table="wiki", column="added", where_clause=None,
                                    top_n=5, schema="druid")
    assert env["row_count"] == 10 and env["null_count"] == 1
    assert env["inferred_type"] == "numeric" and env["mean"] == 12.5
    assert env["top_values"] == [{"value": "1", "count": 5}, {"value": "50", "count": 4}]
    core_sql = next(b["query"] for b in fake.bodies if "row_count" in b["query"])
    assert 'FROM "druid"."wiki"' in core_sql and "CAST(NULL AS DOUBLE)" in core_sql


async def test_introspect_scope_hides_system_schemas(conn, fake):
    fake.on("SCHEMA_NAME", ["s"], ["VARCHAR"],
            [["INFORMATION_SCHEMA"], ["druid"], ["lookup"], ["sys"]])
    scope = await conn.introspect_scope()
    assert [d["name"] for d in scope["databases"]] == ["druid", "lookup"]


def test_capabilities_and_authoring_hook():
    assert CAPABILITIES.write is False and CAPABILITIES.explain is True
    assert "__time" in DruidConnector.authoring_guidance


def test_entry_point_registered():
    from importlib.metadata import distribution

    eps = [ep for ep in distribution("datalic-druid").entry_points
           if ep.group == "datalic.connectors"]
    assert [(e.name, e.value) for e in eps] == [("druid", "datalic_druid:DruidConnector")]
