"""Unit tests for the Timestream connector: botocore's Stubber in front of a real client."""

from __future__ import annotations

import boto3
import pytest
from botocore.stub import ANY, Stubber

from datalic_db_core.read_guard import ReadOnlyQueryError
from datalic_timestream import TimestreamConnector, enforce_timestream_read_only
from datalic_timestream.connector import column_type, datum_value

S = lambda t: {"ScalarType": t}  # noqa: E731


def page(cols: list[tuple[str, str]], rows: list[list], token: str | None = None) -> dict:
    out = {"QueryId": "q", "ColumnInfo": [{"Name": n, "Type": S(t)} for n, t in cols],
           "Rows": [{"Data": [{"NullValue": True} if v is None else {"ScalarValue": str(v)} for v in r]}
                    for r in rows]}
    if token:
        out["NextToken"] = token
    return out


@pytest.fixture
def stubbed():
    client = boto3.client("timestream-query", region_name="us-east-1", aws_access_key_id="x",
                          aws_secret_access_key="y", endpoint_url="https://query.timestream.example")
    stub = Stubber(client)
    stub.activate()
    yield TimestreamConnector({"region": "us-east-1", "database": "iot"}, client=client), stub
    stub.deactivate()


def expect(stub: Stubber, sql: str, resp: dict, token: str | None = None) -> None:
    params = {"QueryString": sql, "MaxRows": ANY}
    if token:
        params["NextToken"] = token
    stub.add_response("query", resp, params)


def test_region_is_required():
    with pytest.raises(ValueError, match="region"):
        TimestreamConnector({})


@pytest.mark.parametrize("sql", [
    'SELECT * FROM "iot"."cpu" WHERE time > ago(1h) LIMIT 5',
    "SELECT bin(time, 5m) AS t, avg(measure_value::double) FROM \"iot\".\"cpu\" GROUP BY 1",
])
def test_reads_pass(sql):
    enforce_timestream_read_only(sql)


@pytest.mark.parametrize("sql", [
    "UNLOAD (SELECT * FROM \"iot\".\"cpu\") TO 's3://bucket/x' WITH (format = 'CSV')",
    "  unload (select 1) to 's3://b/'", "DELETE FROM t", "CREATE TABLE t (a int)", "SELECT 1; SELECT 2",
])
def test_writes_refused(sql):
    with pytest.raises(ReadOnlyQueryError):
        enforce_timestream_read_only(sql)


async def test_execute_pages_converts_and_caps(stubbed):
    c, stub = stubbed
    expect(stub, "SELECT host, cpu FROM x", page([("host", "VARCHAR"), ("cpu", "DOUBLE")], [["a", 1.5], ["b", None]], "t1"))
    expect(stub, "SELECT host, cpu FROM x", page([("host", "VARCHAR"), ("cpu", "DOUBLE")], [["c", 3.0], ["d", 4.0]]),
           token="t1")
    res = await c.execute("SELECT host, cpu FROM x", max_rows=2)
    assert res.rows == [{"host": "a", "cpu": 1.5}, {"host": "b", "cpu": None}]
    assert res.truncated
    stub.assert_no_pending_responses()


async def test_write_never_reaches_the_service(stubbed):
    c, stub = stubbed
    with pytest.raises(PermissionError):
        await c.execute("UNLOAD (SELECT 1) TO 's3://b/'")


async def test_catalog(stubbed):
    c, stub = stubbed
    expect(stub, 'SHOW TABLES FROM "iot"', page([("Table", "VARCHAR")], [["cpu"], ["mem"]]))
    expect(stub, 'DESCRIBE "iot"."cpu"', page([("Column", "VARCHAR"), ("Type", "VARCHAR"),
                                                ("Timestream attribute type", "VARCHAR")],
                                               [["host", "varchar", "DIMENSION"], ["time", "timestamp", "TIMESTAMP"],
                                                ["cpu", "double", "MULTI"]]))
    tables = await c.list_tables()
    assert tables[0] == {"name": "cpu", "schema": "iot", "table_type": "TABLE", "fully_qualified": '"iot"."cpu"'}
    d = await c.describe_table("cpu")
    assert [(x.name, x.data_type, x.description) for x in d.columns] == [
        ("host", "string", "dimension"), ("time", "datetime", "timestamp"), ("cpu", "float", "multi")]


async def test_read_rows_newest_first(stubbed):
    c, stub = stubbed
    expect(stub, 'SELECT * FROM "iot"."cpu" ORDER BY time DESC LIMIT 3', page([("v", "BIGINT")], [[3], [2], [1]]))
    res = await c.read_rows("cpu", limit=2, offset=1)
    assert [r["v"] for r in res.rows] == [2, 1]


async def test_count_rows(stubbed):
    c, stub = stubbed
    expect(stub, 'SELECT COUNT(*) FROM "iot"."cpu"', page([("_col0", "BIGINT")], [[42]]))
    assert await c.count_rows("cpu") == 42


async def test_analyze_column_uses_double_casts(stubbed):
    c, stub = stubbed
    expect(stub, 'DESCRIBE "iot"."cpu"', page([("Column", "VARCHAR"), ("Type", "VARCHAR")], [["cpu", "double"]]))
    stub.add_response("query", page([("row_count", "BIGINT"), ("non_null_count", "BIGINT"), ("distinct_count", "BIGINT"),
                                     ("min_val", "DOUBLE"), ("max_val", "DOUBLE"), ("avg_val", "DOUBLE"),
                                     ("stddev_val", "DOUBLE")], [[4, 4, 4, 1, 4, 2.5, 1.29]]),
                      {"QueryString": ANY, "MaxRows": ANY})
    stub.add_response("query", page([("val", "VARCHAR"), ("cnt", "BIGINT")], [["1.0", 1]]),
                      {"QueryString": ANY, "MaxRows": ANY})
    env = await c.analyze_column("cpu", "cpu")
    assert env["row_count"] == 4 and env["mean"] == 2.5


def test_types_and_values():
    assert column_type(S("BIGINT")) == "bigint"
    assert column_type({"ArrayColumnInfo": {"Type": S("DOUBLE")}}) == "array<double>"
    with pytest.raises(ValueError):
        column_type({"Weird": 1})
    assert datum_value({"ScalarValue": "true"}, S("BOOLEAN")) is True
    assert datum_value({"ArrayValue": [{"ScalarValue": "1"}]}, {"ArrayColumnInfo": {"Type": S("BIGINT")}}) == [1]
    ts = datum_value({"TimeSeriesValue": [{"Time": "2026-11-01 00:00:00", "Value": {"ScalarValue": "2.5"}}]},
                     {"TimeSeriesMeasureValueColumnInfo": {"Type": S("DOUBLE")}})
    assert ts == [{"time": "2026-11-01 00:00:00", "value": 2.5}]


def test_parseable_rewrites_only_outside_quotes():
    """Timestream duration literals and measure_value::double failed the Trino parse, so every
    time-filtered query was refused as "could not be parsed"."""
    from datalic_timestream.read_guard import parseable

    assert parseable("SELECT measure_value::double FROM t WHERE time > ago(15m) AND x = '1h'") == \
        "SELECT measure_value__double FROM t WHERE time > ago(15) AND x = '1h'"
    assert parseable('SELECT "5m" FROM t') == 'SELECT "5m" FROM t'


def test_connector_publishes_its_guard():
    """The connector exposes its own guard because a plain Trino parse refuses ago(15m)."""
    TimestreamConnector.read_only_guard('SELECT * FROM "iot"."cpu" WHERE time > ago(15m)')
    with pytest.raises(ReadOnlyQueryError):
        TimestreamConnector.read_only_guard("UNLOAD (SELECT 1) TO 's3://b/'")
