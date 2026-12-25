"""Connector unit tests against a fake backend (no Aerospike needed)."""
from __future__ import annotations

import pytest

from datalic_aerospike import AUTHORING_GUIDANCE, AerospikeConnector, AerospikeWriteRefused
from datalic_aerospike.connector import info_body, info_command, parse_kv_list, plain
from datalic_aerospike.read_guard import ReadRequest

RECORDS = {
    "carts": {
        "c-01": {"store": "denver", "status": "open", "items": 2, "total": 49.0},
        "c-02": {"store": "boulder", "status": "abandoned", "items": 1, "total": 24.5},
        "c-03": {"store": "denver", "status": "open", "items": 4},
    },
    "inventory": {"TENT-2P": {"qty": 5, "tags": ["tent"]}},
}


class FakeBackend:
    def __init__(self) -> None:
        self.calls: list[ReadRequest] = []
        self.info_calls: list[str] = []

    def close(self) -> None:
        pass

    def info(self, name: str, ns: str | None = None) -> str:
        self.info_calls.append(info_command(name, ns))
        if name == "build":
            return "7.2.0.4"
        if name == "namespaces":
            return "test;retail"
        if name == "sets":
            return "" if ns == "test" else "ns=retail:set=carts:objects=3:tombstones=0;ns=retail:set=inventory:objects=1:tombstones=0;"
        if name == "sindex":
            return "ns=retail:indexname=carts_store:set=carts:bin=store:type=string:indextype=default:state=RW;"
        raise ValueError(name)

    def read(self, req: ReadRequest):
        self.calls.append(req)
        recs = RECORDS.get(req.set, {})
        if req.op == "get":
            items = [(req.key, recs[req.key])] if req.key in recs else []
        elif req.op == "batch_get":
            items = [(k, recs[k]) for k in req.keys if k in recs]
        elif req.op == "query":
            items = [(k, b) for k, b in recs.items() if (b.get(req.where_bin) == req.equals if req.between is None
                                                         else req.between[0] <= b.get(req.where_bin, -10**9) <= req.between[1])]
        else:
            items = list(recs.items())
        if req.bins:
            items = [(k, {n: v for n, v in b.items() if n in req.bins}) for k, b in items]
        return items[: req.limit]


@pytest.fixture
def conn() -> AerospikeConnector:
    return AerospikeConnector({"namespace": "retail"}, client=FakeBackend())


def test_key_and_guidance() -> None:
    assert AerospikeConnector.database_type == "aerospike"
    assert AerospikeConnector.authoring_guidance == AUTHORING_GUIDANCE
    with pytest.raises(ValueError):
        AerospikeConnector({"namespace": "bad ns;"})


def test_info_commands_are_allowlisted() -> None:
    assert info_command("sets", "retail") == "sets/retail"
    with pytest.raises(ValueError):
        info_command("truncate-namespace", "retail")
    with pytest.raises(ValueError):
        info_command("sets", "retail;truncate")
    assert info_body("namespaces\ttest;retail\n") == "test;retail"
    assert parse_kv_list("a=1:b=2;a=3:b=4;") == [{"a": "1", "b": "2"}, {"a": "3", "b": "4"}]


def test_plain() -> None:
    assert plain(b"abc") == "abc" and plain(b"\xff") == "0xff"
    assert plain({"a": (1, b"x")}) == {"a": [1, "x"]}


async def test_catalog(conn) -> None:
    assert await conn.get_version() == "Aerospike 7.2.0.4"
    assert await conn.test_connection()
    tables = await conn.list_tables()
    assert [(t["name"], t["row_count"]) for t in tables] == [("carts", 3), ("inventory", 1)]
    every = await AerospikeConnector({}, client=FakeBackend()).list_tables()
    assert [t["name"] for t in every] == ["retail.carts", "retail.inventory"]
    s = await conn.describe_table("carts")
    cols = {c.name: c for c in s.columns}
    assert cols["key"].primary_key and cols["items"].data_type == "integer" and cols["total"].data_type == "float"
    assert "secondary index carts_store" in cols["store"].native_type
    assert s.row_count == 3
    assert (await conn.introspect_scope())["databases"] == [{"name": "retail", "schema_count": 1, "table_count": 2}]


async def test_execute_shapes(conn) -> None:
    assert (await conn.execute({"set": "carts", "key": "c-02"})).rows == [
        {"key": "c-02", "items": 1, "status": "abandoned", "store": "boulder", "total": 24.5}]
    assert (await conn.execute({"set": "carts", "key": "nope"})).rows == []
    assert (await conn.execute({"set": "carts", "keys": ["c-01", "c-03"]})).row_count == 2
    q = await conn.execute('{"set": "carts", "where": {"bin": "store", "equals": "denver"}, "bins": ["status"]}')
    assert q.rows == [{"key": "c-01", "status": "open"}, {"key": "c-03", "status": "open"}]
    rng = await conn.execute({"set": "carts", "where": {"bin": "items", "between": [2, 5]}})
    assert [r["key"] for r in rng.rows] == ["c-01", "c-03"]
    t = await conn.execute({"set": "carts"}, max_rows=2)
    assert t.row_count == 2 and t.truncated


async def test_execute_refuses_before_backend(conn) -> None:
    for bad in ({"set": "carts", "key": "c-01", "put": {"status": "x"}}, [{"set": "carts"}], {"set": "carts", "apply": "m.f"}):
        with pytest.raises(AerospikeWriteRefused):
            await conn.execute(bad)
    assert conn._backend.calls == []


async def test_read_rows_and_sample(conn) -> None:
    assert [r["key"] for r in (await conn.read_rows("carts", 2, offset=1)).rows] == ["c-02", "c-03"]
    with pytest.raises(ValueError):
        await conn.read_rows("carts", 5, order_by="total")
    with pytest.raises(ValueError):
        await conn.read_rows("carts", 5, offset=20000)
    assert (await conn.sample("retail.inventory", 1)).rows[0]["tags"] == ["tent"]


async def test_analyze_column(conn) -> None:
    env = await conn.analyze_column("carts", "total", schema="retail")
    assert env["null_count"] == 1 and env["mean"] == pytest.approx(36.75) and env["sampled"]
    store = await conn.analyze_column(table="carts", column="status", where_clause='{"bin": "store", "equals": "denver"}', top_n=1)
    assert store["top_values"] == [{"value": "open", "count": 2}]
    with pytest.raises(AerospikeWriteRefused):
        await conn.analyze_column("carts", "status", where_clause="store = 'denver'")
    with pytest.raises(AerospikeWriteRefused):
        await conn.analyze_column("carts", "status", where_clause='{"bin": "store", "equals": "x", "udf": "f"}')
