"""PinotConnector against a fake broker + controller (httpx.MockTransport).

The fake answers the controller REST paths (``/health``, ``/tables``,
``/tables/{t}/schema``, ``/tables/{t}/size``, ``/databases``, ``/version``)
and the broker's ``POST /query/sql`` the way Pinot does, and records every
broker request body so the tests can assert on what the connector sent.
"""

from __future__ import annotations

import json

import httpx
import pytest
from datalic_db_core.read_only import ReadOnlyViolationError

from datalic_pinot import CAPABILITIES, PinotConnector, PinotQueryError
from datalic_pinot.connector import pinot_sql_type, schema_columns

SCHEMA = {
    "schemaName": "airlineStats",
    "dimensionFieldSpecs": [
        {"name": "Carrier", "dataType": "STRING"},
        {"name": "DivAirports", "dataType": "STRING", "singleValueField": False},
    ],
    "metricFieldSpecs": [{"name": "ArrDelay", "dataType": "INT"}],
    "dateTimeFieldSpecs": [{"name": "DaysSinceEpoch", "dataType": "INT",
                            "format": "1:DAYS:EPOCH", "granularity": "1:DAYS"}],
}


class FakePinot:
    def __init__(self) -> None:
        self.bodies: list[dict] = []
        self.headers: list[dict] = []
        self.answers: list[tuple[str, list[str], list[list]]] = []
        self.exception: str | None = None
        self.databases: object = ["default"]

    def on(self, needle: str, columns: list[str], rows: list[list]) -> None:
        self.answers.append((needle, columns, rows))

    def handler(self, request: httpx.Request) -> httpx.Response:
        path = request.url.path
        self.headers.append(dict(request.headers))
        if request.method == "POST" and path == "/query/sql":
            body = json.loads(request.content)
            self.bodies.append(body)
            if self.exception:
                return httpx.Response(200, json={"exceptions": [
                    {"errorCode": 150, "message": self.exception}]})
            for needle, cols, rows in self.answers:
                if needle in body["sql"]:
                    return httpx.Response(200, json={"exceptions": [], "resultTable": {
                        "dataSchema": {"columnNames": cols,
                                       "columnDataTypes": ["STRING"] * len(cols)},
                        "rows": rows}})
            return httpx.Response(200, json={"exceptions": [], "resultTable": {
                "dataSchema": {"columnNames": ["EXPR$0"], "columnDataTypes": ["INT"]},
                "rows": [[1]]}})
        if path == "/health":
            return httpx.Response(200, text="OK")
        if path == "/version":
            return httpx.Response(200, json={"pinot-controller": "1.2.0"})
        if path == "/databases":
            if self.databases is None:
                return httpx.Response(404, text="nope")
            return httpx.Response(200, json=self.databases)
        if path == "/tables":
            if request.headers.get("database") == "sales":
                return httpx.Response(200, json={"tables": ["sales.orders"]})
            return httpx.Response(200, json={"tables": ["baseballStats", "airlineStats"]})
        if path == "/tables/airlineStats/schema":
            return httpx.Response(200, json=SCHEMA)
        if path == "/tables/airlineStats/size":
            return httpx.Response(200, json={
                "tableName": "airlineStats", "reportedSizeInBytes": 2048,
                "offlineSegments": {"segments": {"s1": {}, "s2": {}}}})
        return httpx.Response(404, text="not found")


@pytest.fixture
def fake() -> FakePinot:
    return FakePinot()


@pytest.fixture
def conn(fake: FakePinot) -> PinotConnector:
    return PinotConnector({"broker_host": "broker", "controller_host": "controller",
                           "user": "reader", "password": "pw"},
                          transport=httpx.MockTransport(fake.handler))


async def test_connect_and_test_connection(conn, fake):
    assert await conn.test_connection() is True
    assert await conn.get_version() == "Apache Pinot 1.2.0"


async def test_test_connection_false_when_controller_down():
    def down(request: httpx.Request) -> httpx.Response:
        return httpx.Response(503, text="unavailable")

    c = PinotConnector({"host": "x"}, transport=httpx.MockTransport(down))
    assert await c.test_connection() is False


def test_unknown_scheme_is_refused():
    with pytest.raises(ValueError, match="unknown scheme"):
        PinotConnector({"scheme": "gopher"})


def test_bearer_token_header():
    c = PinotConnector({"token": "abc"})
    assert c._client("h", 1).headers["Authorization"] == "Bearer abc"


async def test_query_options_are_set_by_connector(conn, fake):
    await conn.execute("SELECT 1")
    assert fake.bodies[-1]["queryOptions"] == "timeoutMs=60000"
    c2 = PinotConnector({"use_multistage": True, "timeout_seconds": 5},
                        transport=httpx.MockTransport(fake.handler))
    await c2.execute("SELECT 1")
    assert fake.bodies[-1]["queryOptions"] == "timeoutMs=5000;useMultistageEngine=true"


async def test_schemas_catalogs_and_fallback(conn, fake):
    fake.databases = ["default", "sales"]
    assert await conn.list_schemas() == ["default", "sales"]
    assert await conn.list_catalogs() == ["default"]
    fake.databases = None
    assert await conn.list_schemas() == ["default"]


async def test_list_tables_default_and_named_database(conn, fake):
    tables = await conn.list_tables()
    assert [t["name"] for t in tables] == ["airlineStats", "baseballStats"]
    assert tables[0] == {"name": "airlineStats", "schema": "default", "table_type": "TABLE",
                         "fully_qualified": '"airlineStats"'}
    sales = await conn.list_tables("sales")
    assert sales == [{"name": "orders", "schema": "sales", "table_type": "TABLE",
                      "fully_qualified": '"sales"."orders"'}]
    assert fake.headers[-1]["database"] == "sales"
    assert await conn.list_views() == []


def test_schema_columns_and_type_map():
    cols = schema_columns(SCHEMA)
    assert [c["name"] for c in cols] == ["DaysSinceEpoch", "Carrier", "DivAirports", "ArrDelay"]
    assert cols[2]["multi"] is True and cols[3]["role"] == "metric"
    assert pinot_sql_type("LONG") == "bigint" and pinot_sql_type("BIG_DECIMAL") == "decimal"


async def test_describe_table(conn, fake):
    fake.on("COUNT(*) AS c", ["c"], [[9746]])
    s = await conn.describe_table("airlineStats")
    by = {c.name: c for c in s.columns}
    assert by["DivAirports"].data_type == "array" and by["DivAirports"].native_type == "STRING[]"
    assert by["ArrDelay"].data_type == "integer" and by["Carrier"].data_type == "string"
    assert s.row_count == 9746 and s.total_size_bytes == 2048


async def test_describe_missing_table(conn):
    with pytest.raises(ValueError, match="table not found"):
        await conn.describe_table("nope")


async def test_execute_appends_limit_when_missing(conn, fake):
    fake.on("FROM t", ["a"], [["x"], ["y"], ["z"]])
    r = await conn.execute("SELECT a FROM t;", max_rows=2)
    assert fake.bodies[-1]["sql"] == "SELECT a FROM t LIMIT 3"
    assert r.rows == [{"a": "x"}, {"a": "y"}] and r.truncated is True
    await conn.execute("SELECT a FROM t LIMIT 5", max_rows=2)
    assert fake.bodies[-1]["sql"] == "SELECT a FROM t LIMIT 5"


async def test_execute_paging_appends_or_wraps_multistage(conn, fake):
    await conn.execute("SELECT a FROM t", max_rows=10, order_by="a", order_dir="desc", offset=20)
    assert fake.bodies[-1]["sql"] == 'SELECT a FROM t ORDER BY "a" DESC LIMIT 20, 11'
    assert "useMultistageEngine" not in fake.bodies[-1]["queryOptions"]
    await conn.execute("SELECT a FROM t ORDER BY a LIMIT 50", max_rows=10, order_by="a",
                       offset=5)
    assert fake.bodies[-1]["sql"] == (
        'SELECT * FROM (SELECT a FROM t ORDER BY a LIMIT 50) ORDER BY "a" ASC LIMIT 11 OFFSET 5'
    )
    assert "useMultistageEngine=true" in fake.bodies[-1]["queryOptions"]


async def test_execute_rejects_bad_sort_direction(conn):
    with pytest.raises(ValueError, match="unknown sort direction"):
        await conn.execute("SELECT 1", order_by="a", order_dir="up")


@pytest.mark.parametrize("sql", [
    "SET useMultistageEngine=true; SELECT * FROM t",
    "SELECT * FROM t OPTION(timeoutMs=1)",
    "INSERT INTO t FROM FILE 's3://bucket/x'",
    "SELECT groovy('{\"returnType\":\"INT\"}', 'Runtime.exec(\"id\")') FROM t",
    "DELETE FROM t",
])
async def test_execute_refuses_before_sending(conn, fake, sql):
    with pytest.raises(ReadOnlyViolationError):
        await conn.execute(sql)
    assert fake.bodies == []


async def test_pinot_exception_surfaces(conn, fake):
    fake.exception = "TableDoesNotExistError"
    with pytest.raises(PinotQueryError, match="TableDoesNotExistError"):
        await conn.execute("SELECT * FROM nope")


async def test_explain(conn, fake):
    fake.on("EXPLAIN PLAN FOR", ["Operator", "Operator_Id", "Parent_Id"],
            [["BROKER_REDUCE(limit:10)", 1, 0], ["SELECT", 2, 1]])
    r = await conn.explain("SELECT * FROM t LIMIT 10")
    assert fake.bodies[-1]["sql"] == "EXPLAIN PLAN FOR SELECT * FROM t LIMIT 10"
    assert r.plan_text.startswith("BROKER_REDUCE(limit:10) | 1 | 0")
    with pytest.raises(ValueError, match="EXPLAIN ANALYZE"):
        await conn.explain("SELECT 1", analyze=True)
    with pytest.raises(ReadOnlyViolationError):
        await conn.explain("SET a=1")


async def test_table_and_database_stats(conn, fake):
    fake.on("COUNT(*) AS c", ["c"], [[7]])
    st = await conn.get_table_stats("airlineStats")
    assert st.row_count == 7 and st.extra == {"segment_count": 2}
    db = await conn.get_database_stats()
    assert db.table_count == 2 and "1.2.0" in db.version


async def test_sample_read_rows_counts(conn, fake):
    fake.on("COUNT(*) AS c", ["c"], [[42]])
    await conn.sample("airlineStats", 3)
    assert fake.bodies[-1]["sql"] == 'SELECT * FROM "airlineStats" LIMIT 3'
    await conn.read_rows("airlineStats", limit=5, offset=10, order_by="Carrier")
    assert fake.bodies[-1]["sql"] == 'SELECT * FROM "airlineStats" ORDER BY "Carrier" ASC LIMIT 10, 5'
    assert await conn.count_rows("airlineStats") == 42
    assert await conn.count_query("SELECT * FROM t;") == 42
    assert fake.bodies[-1]["sql"] == "SELECT COUNT(*) AS c FROM (SELECT * FROM t) AS _c"
    assert "useMultistageEngine=true" in fake.bodies[-1]["queryOptions"]
    with pytest.raises(ReadOnlyViolationError):
        await conn.count_query("SELECT 1 OPTION(x=1)")


async def test_analyze_column_accepts_schema_and_uses_pinot_spelling(conn, fake):
    fake.on("COUNT(*) AS row_count", ["row_count", "non_null_count", "distinct_count",
                                      "min_val", "max_val", "avg_val", "stddev_val"],
            [[10, 10, 3, -5, 90, 12.5, 3.1]])
    fake.on("AS value", ["value", "cnt"], [["1", 5], ["2", 3]])
    env = await conn.analyze_column(table="airlineStats", column="ArrDelay",
                                    where_clause="Carrier = 'AA'", top_n=5, schema="default")
    assert env["inferred_type"] == "numeric" and env["stddev"] == 3.1
    assert env["top_values"] == [{"value": "1", "count": 5}, {"value": "2", "count": 3}]
    core = next(b["sql"] for b in fake.bodies if "row_count" in b["sql"])
    assert 'FROM "airlineStats" WHERE' in core and '"default"' not in core
    assert "STDDEV_SAMP(" in core
    top = next(b["sql"] for b in fake.bodies if "AS value" in b["sql"])
    assert "CAST(\"ArrDelay\" AS STRING)" in top


async def test_analyze_column_where_clause_is_guarded(conn, fake):
    with pytest.raises(ReadOnlyViolationError):
        await conn.analyze_column(table="airlineStats", column="ArrDelay",
                                  where_clause="1=1) OPTION(timeoutMs=1")
    assert fake.bodies == []


async def test_introspect_scope(conn, fake):
    fake.databases = ["default", "sales"]
    scope = await conn.introspect_scope()
    assert [d["name"] for d in scope["databases"]] == ["default", "sales"]


def test_capabilities_and_authoring_hook():
    assert CAPABILITIES.write is False and CAPABILITIES.paging is True
    assert "LIMIT" in PinotConnector.authoring_guidance


def test_entry_point_registered():
    from importlib.metadata import distribution

    eps = [ep for ep in distribution("datalic-pinot").entry_points
           if ep.group == "datalic.connectors"]
    assert [(e.name, e.value) for e in eps] == [("pinot", "datalic_pinot:PinotConnector")]


async def test_analyze_string_column_skips_min_max(conn, fake):
    """Pinot MIN/MAX are numeric-only: profiling a STRING column through the
    shared mixin failed live with NumberFormatException ("AA") on the
    QuickStart's baseballStats.league. String columns use their own path."""
    fake.on("DISTINCTCOUNT(", ["row_count", "non_null_count", "distinct_count"], [[10, 9, 2]])
    fake.on('AS "value"', ["value", "cnt"], [["AA", 6], ["NL", 3]])
    env = await conn.analyze_column(table="airlineStats", column="Carrier", top_n=5)
    assert env["inferred_type"] == "string" and env["min"] is None
    assert env["null_count"] == 1 and env["distinct_count"] == 2
    assert env["top_values"] == [{"value": "AA", "count": 6}, {"value": "NL", "count": 3}]
    assert not any("MIN(" in b["sql"] for b in fake.bodies)
