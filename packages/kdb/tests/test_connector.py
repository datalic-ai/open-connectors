"""Unit tests with a fake q client (no kdb+ process; see README)."""
from __future__ import annotations

import datetime as dt
from typing import Any

import pytest

from datalic_kdb import KdbConnector, QQueryRefused
from datalic_kdb.authoring import AUTHORING_GUIDANCE
from datalic_kdb.connector import plain, q_type, to_rows

META = {"c": ["ts", "warehouse", "zone", "temperature", "tags"], "t": ["p", "s", "s", "f", "S"],
        "f": ["", "", "", "", ""], "a": ["", "g", "", "", ""]}


class _Res:
    def __init__(self, v: Any) -> None:
        self.v = v

    def py(self) -> Any:
        return self.v


class FakeQ:
    def __init__(self) -> None:
        self.sent: list[str] = []

    def __call__(self, text: str) -> Any:
        self.sent.append(text)
        if text.startswith('"kdb+ "'):
            return _Res(b"kdb+ 4.1 2025.02.18")
        if text == "string tables[]":
            return _Res([b"sensors", b"api"])
        if "meta x" in text:
            if text.endswith("nope"):
                return _Res({})
            return _Res(META)
        if text.startswith("string keys"):
            return _Res([])
        if text.startswith("count "):
            return 360
        if text.startswith("exec count i"):
            return _Res(10)
        if text.startswith("exec sum not null"):
            return _Res(9)
        if text.startswith("exec count distinct zone"):
            return _Res(3)
        if text.startswith("exec count distinct"):
            return _Res(500)
        if text.startswith("exec min"):
            return _Res(3.5)
        if text.startswith("exec max"):
            return _Res(18.9)
        if text.startswith("exec avg"):
            return _Res(11.0)
        if text.startswith("exec sdev"):
            return _Res(float("nan"))
        if text.startswith("0!select[") and "by v:zone" in text:
            return _Res({"v": ["ambient", "cold", ""], "n": [5, 3, 1]})
        if text.startswith("select["):
            return _Res({"ts": [dt.datetime(2026, 11, 1)], "warehouse": ["dub-1"]})
        if "sublist" in text:
            return _Res({"zone": ["cold", "ambient", "dock"], "n": [2, 3, 1]})
        raise AssertionError(f"unexpected q: {text}")


@pytest.fixture
def conn() -> KdbConnector:
    return KdbConnector({"host": "q"}, client=FakeQ())


async def test_version_and_test_connection(conn: KdbConnector) -> None:
    assert await conn.get_version() == "kdb+ 4.1 2025.02.18"
    assert await conn.test_connection()


async def test_test_connection_false_on_error() -> None:
    def broken(text: str) -> Any:
        raise ConnectionError("refused")
    assert await KdbConnector({}, client=broken).test_connection() is False


async def test_list_tables_and_scope(conn: KdbConnector) -> None:
    assert [t["name"] for t in await conn.list_tables()] == ["api", "sensors"]
    assert (await conn.introspect_scope())["databases"][0]["table_count"] == 2


async def test_describe_table(conn: KdbConnector) -> None:
    s = await conn.describe_table("sensors")
    cols = {c.name: c for c in s.columns}
    assert cols["ts"].data_type == "datetime" and cols["warehouse"].native_type == "symbol · attr g"
    assert cols["tags"].data_type == "array" and s.table_type == "TABLE"
    with pytest.raises(ValueError):
        await conn.describe_table("nope")
    with pytest.raises(QQueryRefused):
        await conn.describe_table("system")


async def test_execute_wraps_guarded_query(conn: KdbConnector) -> None:
    r = await conn.execute("select n:count i by zone from sensors", max_rows=2)
    assert r.row_count == 2 and r.truncated and r.columns == ["zone", "n"]
    assert conn._client.sent[-1].endswith("3 sublist (select n:count i by zone from sensors)")
    await conn.execute_query("exec distinct zone from sensors")


async def test_execute_refuses_before_sending(conn: KdbConnector) -> None:
    for bad in ("\\l evil.q", "select from t; system \"ls\"", {"q": "select from t"}):
        with pytest.raises(QQueryRefused):
            await conn.execute(bad)
    assert conn._client.sent == []


async def test_read_rows_and_sample(conn: KdbConnector) -> None:
    r = await conn.read_rows("sensors", 5, offset=10, order_by="temperature", order_dir="desc")
    assert r.rows[0]["ts"] == "2026-11-01T00:00:00"
    assert conn._client.sent[-1] == "select[10 5;>temperature] from 0!sensors"
    await conn.sample("sensors", 3)
    assert conn._client.sent[-1] == "select[0 3] from 0!sensors"
    with pytest.raises(ValueError):
        await conn.read_rows("sensors", 5, order_by="nope")
    with pytest.raises(ValueError):
        await conn.read_rows("sensors", 5, order_by="zone", order_dir="up")


async def test_count_rows(conn: KdbConnector) -> None:
    assert await conn.count_rows("sensors") == 360


async def test_analyze_numeric(conn: KdbConnector) -> None:
    env = await conn.analyze_column("sensors", "temperature", where_clause="zone=`cold", schema="ignored")
    assert env["row_count"] == 10 and env["null_count"] == 1 and env["min"] == 3.5 and env["mean"] == 11.0
    assert env["stddev"] is None and "high cardinality" in env["top_values_skipped_reason"]
    assert any(s.endswith("from 0!sensors where zone=`cold") for s in conn._client.sent)


async def test_analyze_symbol_top_values(conn: KdbConnector) -> None:
    env = await conn.analyze_column("sensors", "zone")
    assert env["inferred_type"] == "string" and env["distinct_count"] == 3
    assert env["top_values"] == [{"value": "ambient", "count": 5}, {"value": "cold", "count": 3}]


async def test_analyze_list_column_is_skipped(conn: KdbConnector) -> None:
    env = await conn.analyze_column("sensors", "tags")
    assert env["top_values_skipped_reason"] == "list column"


async def test_analyze_where_clause_cannot_smuggle_code(conn: KdbConnector) -> None:
    for bad in ("x; system \"ls\"", "a:1", "hopen 5000", "s=`:file"):
        with pytest.raises(QQueryRefused):
            await conn.analyze_column("sensors", "zone", where_clause=bad)
    with pytest.raises(ValueError):
        await conn.analyze_column("sensors", "nope")
    with pytest.raises(ValueError):
        await conn.analyze_column("sensors", "zone", top_n=0)


def test_helpers() -> None:
    assert q_type("j") == ("integer", "long") and q_type("P") == ("array", "list of timestamp")
    for bad in ("q", "Q", "", "ab", None):
        with pytest.raises(ValueError):
            q_type(bad)
    assert plain(float("nan")) is None and plain(b"x") == "x" and plain(dt.timedelta(seconds=1)) == "0:00:01"
    assert to_rows({"a": [1, 2], "b": ["x", "y"]}) == [{"a": 1, "b": "x"}, {"a": 2, "b": "y"}]
    assert to_rows({"k": 1}) == [{"key": "k", "value": 1}]
    assert to_rows([1, 2]) == [{"value": 1}, {"value": 2}] and to_rows(5) == [{"value": 5}]


def test_authoring_guidance_is_structural_and_its_example_passes_the_guard() -> None:
    assert KdbConnector.authoring_guidance == AUTHORING_GUIDANCE
    for token in ("warehouse", "revenue", "QoQ", "EMEA", "region"):
        assert token not in AUTHORING_GUIDANCE
    concrete = ("select a:avg v by b:5 xbar ts from t where s=`x, ts within "
                "2026.01.31D09:30:00.000 2026.01.31D10:00:00.000")
    assert assert_ok(concrete)


def assert_ok(q: str) -> str:
    from datalic_kdb.read_guard import assert_read_only
    return assert_read_only(q)
