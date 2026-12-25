"""Unit tests for the ksqlDB connector over httpx's MockTransport (no server)."""

from __future__ import annotations

import asyncio
import json

import httpx
import pytest

from datalic_ksqldb import KsqlDBConnector
from datalic_ksqldb.connector import column_envelope

HEADER = {"queryId": "q1", "columnNames": ["REGION", "N"], "columnTypes": ["STRING", "BIGINT"]}


class Server:
    """A fake ksqlDB REST API: records requests, answers by path and statement."""

    def __init__(self, rows: list[list] | None = None, hang: bool = False) -> None:
        self.requests: list[tuple[str, dict]] = []
        self.rows = rows if rows is not None else [["EU", 2], ["US", 1]]
        self.hang = hang

    def handler(self, request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content or b"{}")
        self.requests.append((request.url.path, body))
        if request.url.path == "/info":
            return httpx.Response(200, json={"KsqlServerInfo": {"version": "7.7.1", "serverStatus": "RUNNING"}})
        if request.url.path == "/query-stream":
            if "nope" in body["sql"]:
                return httpx.Response(400, json={"@type": "statement_error", "error_code": 40001,
                                                 "message": "NOPE does not exist."})
            lines = [json.dumps(HEADER)] + [json.dumps(r) for r in self.rows]

            async def stream():
                for line in lines:
                    yield (line + "\n").encode()
                if self.hang:
                    await asyncio.sleep(30)

            return httpx.Response(200, content=stream())
        text = body["ksql"]
        if text == "SHOW STREAMS;":
            return httpx.Response(200, json=[{"@type": "streams", "streams": [
                {"type": "STREAM", "name": "ORDERS", "topic": "orders", "valueFormat": "JSON"},
                {"type": "STREAM", "name": "KSQL_PROCESSING_LOG", "topic": "log"}]}])
        if text == "SHOW TABLES;":
            return httpx.Response(200, json=[{"@type": "tables", "tables": [
                {"type": "TABLE", "name": "BY_REGION", "topic": "BY_REGION", "valueFormat": "JSON"}]}])
        if text.startswith("DESCRIBE"):
            return httpx.Response(200, json=[{"@type": "sourceDescription", "sourceDescription": {
                "name": "BY_REGION", "type": "TABLE", "fields": [
                    {"name": "REGION", "schema": {"type": "STRING"}, "type": "KEY"},
                    {"name": "N", "schema": {"type": "BIGINT"}},
                    {"name": "TAGS", "schema": {"type": "ARRAY", "memberSchema": {"type": "STRING"}}}]}}])
        return httpx.Response(400, json={"@type": "statement_error", "message": f"unexpected {text}"})


def conn(server: Server, **cfg) -> KsqlDBConnector:
    return KsqlDBConnector({"url": "http://ksql:8088", **cfg}, transport=httpx.MockTransport(server.handler))


async def test_version_and_test_connection():
    c = conn(Server())
    assert await c.get_version() == "ksqlDB 7.7.1"
    assert await c.test_connection()


async def test_list_tables_leaves_out_the_processing_log():
    tables = await conn(Server()).list_tables()
    assert [(t["name"], t["table_type"]) for t in tables] == [("BY_REGION", "TABLE"), ("ORDERS", "STREAM")]


async def test_describe_marks_key_columns_and_nested_types():
    d = await conn(Server()).describe_table("BY_REGION")
    cols = {c.name: c for c in d.columns}
    assert cols["REGION"].primary_key and d.table_type == "TABLE"
    assert cols["TAGS"].native_type == "ARRAY<STRING>" and cols["TAGS"].data_type == "array"


async def test_pull_query_rows():
    s = Server()
    res = await conn(s).execute("SELECT * FROM by_region;")
    assert res.rows == [{"REGION": "EU", "N": 2}, {"REGION": "US", "N": 1}]
    assert s.requests[-1][1] == {"sql": "SELECT * FROM by_region;", "properties": {"auto.offset.reset": "earliest"}}
    assert not res.truncated


async def test_row_cap_truncates():
    res = await conn(Server(rows=[["a", i] for i in range(10)])).execute("SELECT * FROM t;", max_rows=3)
    assert res.row_count == 3 and res.truncated


async def test_push_query_gets_a_limit_and_a_time_cap():
    s = Server(hang=True)
    res = await conn(s, push_seconds=0.2).execute("SELECT region, COUNT(*) AS n FROM o GROUP BY region EMIT CHANGES;",
                                                 max_rows=50)
    assert s.requests[-1][1]["sql"].endswith("EMIT CHANGES LIMIT 50;")
    assert res.truncated and res.query_type == "ksql_push" and res.row_count == 2


async def test_write_never_reaches_the_server():
    s = Server()
    with pytest.raises(PermissionError):
        await conn(s).execute("DROP STREAM orders DELETE TOPIC;")
    assert s.requests == []


async def test_server_error_is_reported():
    with pytest.raises(Exception, match="NOPE does not exist"):
        await conn(Server()).execute("SELECT * FROM nope;")


async def test_admin_statement_rows():
    res = await conn(Server()).execute("SHOW TABLES;")
    assert res.rows[0]["name"] == "BY_REGION"


async def test_read_rows_offsets_and_sorts_the_page():
    s = Server(rows=[["c", 3], ["a", 1], ["b", 2]])
    res = await conn(s).read_rows("BY_REGION", limit=2, offset=1, order_by="N", order_dir="desc")
    assert s.requests[-1][1]["sql"] == "SELECT * FROM BY_REGION LIMIT 3;"
    assert [r["N"] for r in res.rows] == [2, 1]


async def test_read_rows_rejects_bad_names():
    with pytest.raises(ValueError):
        await conn(Server()).read_rows("x; DROP", limit=1)


def test_column_envelope_numeric_and_top_values():
    env = column_envelope([1, 2, 2, None], "integer", top_n=5)
    assert env["row_count"] == 4 and env["null_count"] == 1 and env["distinct_count"] == 2
    assert env["min"] == 1 and env["max"] == 2 and env["top_values"][0] == {"value": 2, "count": 2}


def test_column_envelope_high_cardinality_skips_top_values():
    env = column_envelope([str(i) for i in range(50)], "string", top_n=2)
    assert env["top_values"] == [] and "high cardinality" in env["top_values_skipped_reason"]


def test_connector_publishes_its_guard_and_no_aggregation():
    assert KsqlDBConnector.query_aggregates is False
    with pytest.raises(ValueError):
        KsqlDBConnector.read_only_guard("TERMINATE ALL;")
    KsqlDBConnector.read_only_guard("SHOW STREAMS;")
