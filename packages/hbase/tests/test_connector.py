"""Connector unit tests against a fake backend (no HBase needed)."""
from __future__ import annotations

import pytest

from datalic_hbase import AUTHORING_GUIDANCE, HBaseConnector, HBaseWriteRefused
from datalic_hbase.connector import prefix_end, row_dict
from datalic_hbase.profile import decode_bytes, profile_values
from datalic_hbase.read_guard import ReadRequest


class FakeBackend:
    def __init__(self) -> None:
        self.rows = {
            b"cust#0001": {"cart:status": b"open", "cart:total": b"129.50", "cart:items": (3).to_bytes(8, "big")},
            b"cust#0002": {"cart:status": b"abandoned", "cart:total": b"59.00"},
            b"cust#0003": {"cart:status": b"open", "cart:total": b"12.00", "meta:channel": b"web"},
            b"sess#0001": {"sess:page": b"/tents"},
        }
        self.calls: list[ReadRequest] = []
        self.closed = False

    def list_tables(self) -> list[str]:
        return ["carts", "inventory", "ops:audit"]

    def families(self, table: str) -> list[str]:
        return ["cart", "meta", "sess", "unused"]

    def close(self) -> None:
        self.closed = True

    def read(self, req: ReadRequest):
        self.calls.append(req)
        keys = sorted(self.rows)
        if req.op == "get":
            keys = [k for k in keys if k == req.row_key.encode()]
        elif req.op == "multi_get":
            keys = [k for k in keys if k.decode() in req.row_keys]
        elif req.op == "prefix":
            keys = [k for k in keys if k.startswith(req.prefix.encode())]
        elif req.op == "range":
            keys = [k for k in keys if (req.start is None or k >= req.start.encode()) and (req.end is None or k < req.end.encode())]
        out = []
        for k in keys:
            cells = self.rows[k]
            if req.columns:
                cells = {c: v for c, v in cells.items() if any(c == w or c.split(":")[0] == w for w in req.columns)}
                if not cells:
                    continue
            out.append((k, cells))
        return out[: req.limit]


@pytest.fixture
def conn() -> HBaseConnector:
    return HBaseConnector({"host": "h"}, client=FakeBackend())


def test_qualify_namespace() -> None:
    from datalic_hbase.connector import qualify

    assert qualify("carts", "retail") == "retail:carts"
    assert qualify("carts", "default") == "carts"
    assert qualify("ns:carts", "other") == "ns:carts"


def test_entry_point_key_and_guidance() -> None:
    assert HBaseConnector.database_type == "hbase"
    assert HBaseConnector.authoring_guidance == AUTHORING_GUIDANCE
    for banned in ("QoQ", "YoY", "EMEA", "customers", "orders"):
        assert banned not in AUTHORING_GUIDANCE


async def test_list_tables(conn) -> None:
    assert [t["name"] for t in await conn.list_tables()] == ["carts", "inventory", "ops:audit"]
    assert [t["name"] for t in await conn.list_tables("ops")] == ["ops:audit"]
    assert [d["name"] for d in (await conn.introspect_scope())["databases"]] == ["default", "ops"]
    assert await conn.test_connection()


async def test_describe_table_lists_sampled_qualifiers_and_empty_families(conn) -> None:
    s = await conn.describe_table("carts")
    cols = {c.name: c for c in s.columns}
    assert cols["row_key"].primary_key
    assert cols["cart:total"].data_type == "float"
    assert cols["cart:items"].data_type == "integer"
    assert "unused:*" in cols


async def test_execute_get_prefix_range_multi(conn) -> None:
    r = await conn.execute({"table": "carts", "row_key": "cust#0001"})
    assert r.rows == [{"row_key": "cust#0001", "cart:items": 3, "cart:status": "open", "cart:total": "129.50"}]
    assert [x["row_key"] for x in (await conn.execute('{"table": "carts", "prefix": "cust#"}')).rows] == ["cust#0001", "cust#0002", "cust#0003"]
    assert [x["row_key"] for x in (await conn.execute({"table": "carts", "start": "cust#0002", "end": "sess"})).rows] == ["cust#0002", "cust#0003"]
    assert len((await conn.execute({"table": "carts", "row_keys": ["cust#0001", "sess#0001"]})).rows) == 2


async def test_execute_truncates_at_max_rows(conn) -> None:
    r = await conn.execute({"table": "carts", "limit": 50}, max_rows=2)
    assert r.row_count == 2 and r.truncated


async def test_execute_refuses_writes_before_the_backend(conn) -> None:
    with pytest.raises(HBaseWriteRefused):
        await conn.execute({"table": "carts", "row_key": "k", "set_cell": {"cart:status": "x"}})
    with pytest.raises(HBaseWriteRefused):
        await conn.execute([{"table": "carts"}])
    assert conn._backend.calls == []


async def test_read_rows_pages_by_slicing(conn) -> None:
    r = await conn.read_rows("carts", limit=2, offset=1)
    assert [x["row_key"] for x in r.rows] == ["cust#0002", "cust#0003"]
    with pytest.raises(ValueError):
        await conn.read_rows("carts", 10, order_by="cart:total")
    with pytest.raises(ValueError):
        await conn.read_rows("carts", 10, offset=20000)
    assert (await conn.sample("carts", 1)).row_count == 1


async def test_analyze_column_profiles_a_qualifier(conn) -> None:
    env = await conn.analyze_column("carts", "cart:total", schema="ignored")
    assert env["inferred_type"] == "numeric" and env["min"] == 12.0 and env["max"] == 129.5
    assert env["sampled"] is True
    status = await conn.analyze_column(table="carts", column="cart:status", where_clause="cust#", top_n=1)
    assert status["top_values"] == [{"value": "open", "count": 2}]
    assert conn._backend.calls[-1].op == "prefix"
    ranged = await conn.analyze_column("carts", "row_key", where_clause='{"start": "cust#0002"}')
    assert ranged["row_count"] == 3


async def test_analyze_column_refuses_bad_where(conn) -> None:
    with pytest.raises(HBaseWriteRefused):
        await conn.analyze_column("carts", "cart:total", where_clause='{"delete": true}')


def test_prefix_end() -> None:
    assert prefix_end(b"ab") == b"ac"
    assert prefix_end(b"a\xff") == b"b"
    assert prefix_end(b"\xff\xff") is None


def test_decode_and_row_dict() -> None:
    assert decode_bytes(b"hello") == "hello"
    assert decode_bytes((-5).to_bytes(8, "big", signed=True)) == -5
    assert decode_bytes(b"\x00\x01") == "0x0001"
    assert row_dict(b"k", {"f:b": b"2", "f:a": b"1"}) == {"row_key": "k", "f:a": "1", "f:b": "2"}


def test_profile_values() -> None:
    env = profile_values(["1", "2", None, "3"], 2, sampled=True)
    assert env["null_count"] == 1 and env["mean"] == 2.0 and env["inferred_type"] == "numeric"
    assert profile_values([], 5, sampled=False)["top_values_skipped_reason"]
    assert profile_values(["a", "b", "a"], 1, sampled=True)["top_values"] == [{"value": "a", "count": 2}]
    with pytest.raises(ValueError):
        profile_values(["a"], 0, sampled=True)


async def test_scan_filter_reaches_the_backend(conn) -> None:
    await conn.execute({"table": "carts", "prefix": "cust#", "filter": "KeyOnlyFilter()"})
    assert conn._backend.calls[-1].filter == "KeyOnlyFilter()"
    await conn.analyze_column("carts", "cart:status", where_clause='{"prefix": "cust#", "filter": "PageFilter(5)"}')
    assert conn._backend.calls[-1].filter == "PageFilter(5)"


async def test_execute_refuses_unlisted_filter_before_the_backend(conn) -> None:
    with pytest.raises(HBaseWriteRefused):
        await conn.execute({"table": "carts", "prefix": "c", "filter": "DeleteAll()"})
    assert conn._backend.calls == []
