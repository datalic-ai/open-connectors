"""Connector unit tests against a fake backend (no Azure account needed)."""
from __future__ import annotations

import datetime as dt

import pytest

from datalic_azuretable import AUTHORING_GUIDANCE, AzureTableConnector, AzureTableWriteRefused
from datalic_azuretable.connector import entity_row, plain
from datalic_azuretable.read_guard import ReadRequest

TS = dt.datetime(2026, 11, 1, 12, 0, tzinfo=dt.timezone.utc)
ENTITIES = [
    {"PartitionKey": "boulder", "RowKey": "cust-0001", "Timestamp": TS, "Status": "open", "Items": 2, "Total": 49.0},
    {"PartitionKey": "denver", "RowKey": "cust-0003", "Timestamp": TS, "Status": "open", "Items": 4},
    {"PartitionKey": "denver", "RowKey": "cust-0006", "Timestamp": TS, "Status": "abandoned", "Items": 2, "Total": 49.0},
]


class FakeBackend:
    def __init__(self) -> None:
        self.calls: list[ReadRequest] = []

    def close(self) -> None:
        pass

    def list_tables(self) -> list[str]:
        return ["carts", "inventory"]

    def read(self, req: ReadRequest):
        self.calls.append(req)
        rows = [dict(e) for e in ENTITIES]
        if req.partition_key is not None:
            rows = [e for e in rows if e["PartitionKey"] == req.partition_key]
        if req.row_key is not None:
            rows = [e for e in rows if e["RowKey"] == req.row_key]
        if req.filter == "Items ge 3":
            rows = [e for e in rows if e["Items"] >= 3]
        if req.select:
            rows = [{k: e.get(k) for k in req.select} for e in rows]
        return rows[: req.limit]


@pytest.fixture
def conn() -> AzureTableConnector:
    return AzureTableConnector({"connection_string": "UseDevelopmentStorage=true"}, client=FakeBackend())


def test_key_guidance_and_config() -> None:
    assert AzureTableConnector.database_type == "azuretable"
    assert AzureTableConnector.authoring_guidance == AUTHORING_GUIDANCE
    with pytest.raises(ValueError):
        AzureTableConnector({})


def test_plain_and_entity_row() -> None:
    class Typed:
        edm_type = "Edm.Int64"
        value = 2**40

    assert plain(Typed()) == 2**40
    assert plain(dt.datetime(2026, 1, 1)) == "2026-01-01T00:00:00+00:00"
    assert plain(b"\x01") == "0x01"
    assert list(entity_row({"b": 1, "RowKey": "r", "a": 2, "PartitionKey": "p"})) == ["PartitionKey", "RowKey", "a", "b"]


async def test_catalog(conn) -> None:
    assert [t["fully_qualified"] for t in await conn.list_tables()] == ["devstoreaccount1.carts", "devstoreaccount1.inventory"]
    assert await conn.test_connection()
    cols = {c.name: c for c in (await conn.describe_table("carts")).columns}
    assert cols["PartitionKey"].primary_key and cols["RowKey"].primary_key
    assert cols["Items"].data_type == "integer" and cols["Total"].data_type == "float" and cols["Status"].data_type == "string"
    assert (await conn.introspect_scope())["databases"][0]["table_count"] == 2


async def test_execute_shapes(conn) -> None:
    one = await conn.execute({"table": "carts", "partition_key": "denver", "row_key": "cust-0003"})
    assert one.rows[0]["RowKey"] == "cust-0003" and one.rows[0]["Timestamp"] == "2026-11-01T12:00:00+00:00"
    assert (await conn.execute({"table": "carts", "partition_key": "denver"})).row_count == 2
    assert [r["RowKey"] for r in (await conn.execute('{"table": "carts", "filter": "Items ge 3"}')).rows] == ["cust-0003"]
    t = await conn.execute({"table": "carts"}, max_rows=2)
    assert t.row_count == 2 and t.truncated


async def test_execute_refuses_before_backend(conn) -> None:
    for bad in ({"table": "carts", "upsert_entity": {}}, [{"table": "carts"}], {"table": "carts", "filter": "startswith(Status,'o')"}):
        with pytest.raises(AzureTableWriteRefused):
            await conn.execute(bad)
    assert conn._backend.calls == []


async def test_read_rows(conn) -> None:
    assert [r["RowKey"] for r in (await conn.read_rows("carts", 2, offset=1)).rows] == ["cust-0003", "cust-0006"]
    with pytest.raises(ValueError):
        await conn.read_rows("carts", 2, order_by="Total")
    with pytest.raises(ValueError):
        await conn.read_rows("carts", 2, order_dir="desc")
    assert (await conn.sample("carts", 1)).row_count == 1


async def test_analyze_column(conn) -> None:
    env = await conn.analyze_column("carts", "Total", schema="ignored")
    assert env["null_count"] == 1 and env["mean"] == 49.0 and env["sampled"]
    hi = await conn.analyze_column(table="carts", column="Status", where_clause="Items ge 3", top_n=5)
    assert hi["top_values"] == [{"value": "open", "count": 1}]
    assert conn._backend.calls[-1].filter == "Items ge 3"
    with pytest.raises(AzureTableWriteRefused):
        await conn.analyze_column("carts", "Status", where_clause="Status eq 'a' $top=1")
