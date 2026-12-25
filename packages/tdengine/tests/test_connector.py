"""Unit tests with a fake REST client (no server)."""
from __future__ import annotations

from typing import Any

import pytest

from datalic_tdengine import TDengineConnector, TDengineWriteRefused
from datalic_tdengine.authoring import AUTHORING_GUIDANCE
from datalic_tdengine.connector import ident, normal_type, plain


class _Resp:
    def __init__(self, body: Any, status: int = 200) -> None:
        self._body, self.status_code, self.text = body, status, str(body)

    def json(self) -> Any:
        if isinstance(self._body, Exception):
            raise self._body
        return self._body


def _ok(cols: list[str], data: list[list[Any]]) -> _Resp:
    return _Resp({"code": 0, "column_meta": [[c, "VARCHAR", 8] for c in cols], "data": data, "rows": len(data)})


DESCRIBE = [["ts", "TIMESTAMP", 8, ""], ["temperature", "FLOAT", 4, ""], ["zone", "VARCHAR", 16, "TAG"],
            ["warehouse", "VARCHAR", 16, "TAG"]]


class FakeClient:
    def __init__(self) -> None:
        self.calls: list[tuple[str, str]] = []

    async def post(self, path: str, content: bytes = b"") -> _Resp:
        sql = content.decode()
        self.calls.append((path, sql))
        if sql == "SELECT SERVER_VERSION()":
            return _ok(["v"], [["3.3.4.3"]])
        if "ins_stables" in sql:
            return _ok(["stable_name"], [["sensors"], ["api_latency"]])
        if "ins_tables" in sql:
            return _ok(["table_name"], [["stock_levels"]])
        if sql.startswith("DESCRIBE"):
            if "nope" in sql:
                return _Resp({"code": 9731, "desc": "Table does not exist"})
            return _ok(["field", "type", "length", "note"], DESCRIBE)
        if sql == "SHOW DATABASES":
            return _ok(["name"], [["information_schema"], ["performance_schema"], ["shop"]])
        if sql.startswith("SELECT COUNT(*), COUNT("):
            return _ok(["a", "b"], [[10, 9]])
        if sql.startswith("SELECT MIN(`temperature`)"):
            return _ok(["a", "b", "c", "d"], [[3.5, 18.9, 11.0, 5.5]])
        if sql.startswith("SELECT COUNT(*) FROM (SELECT DISTINCT `zone`"):
            return _ok(["n"], [[3]])
        if sql.startswith("SELECT COUNT(*) FROM (SELECT DISTINCT"):
            return _ok(["n"], [[500]])
        if sql.startswith("SELECT `zone`, COUNT(*)"):
            return _ok(["zone", "n"], [["cold", 5], ["ambient", 3], [None, 1]])
        if sql.startswith("SELECT COUNT(*) FROM"):
            return _ok(["count(*)"], [[42]])
        if "SELECT bad" in sql:
            return _Resp({"code": 9730, "desc": "syntax error"})
        if sql.startswith("SELECT * FROM (SELECT * FROM shop.sensors) LIMIT"):
            return _ok(["ts", "temperature"], [["2026-11-01T00:00:00Z", 1.0]] * 3)
        return _ok(["ts", "temperature"], [["2026-11-01T00:00:00Z", 1.0], ["2026-11-01T00:01:00Z", 2.0]])


@pytest.fixture
def conn() -> TDengineConnector:
    return TDengineConnector({"database": "shop"}, client=FakeClient())


async def test_version_and_test_connection(conn: TDengineConnector) -> None:
    assert await conn.get_version() == "TDengine 3.3.4.3"
    assert await conn.test_connection()
    assert conn._client.calls[0][0] == "/rest/sql/shop"


async def test_test_connection_false_on_error() -> None:
    class Broken(FakeClient):
        async def post(self, path: str, content: bytes = b"") -> _Resp:
            return _Resp(ValueError("not json"), 502)
    assert await TDengineConnector({}, client=Broken()).test_connection() is False


async def test_list_tables(conn: TDengineConnector) -> None:
    tables = await conn.list_tables()
    assert [(t["name"], t["type"]) for t in tables] == [("api_latency", "SUPER TABLE"), ("sensors", "SUPER TABLE"),
                                                        ("stock_levels", "TABLE")]


async def test_list_tables_needs_database() -> None:
    with pytest.raises(ValueError):
        await TDengineConnector({}, client=FakeClient()).list_tables()


async def test_describe_marks_tags(conn: TDengineConnector) -> None:
    s = await conn.describe_table("sensors")
    cols = {c.name: c for c in s.columns}
    assert cols["ts"].primary_key and cols["ts"].data_type == "datetime"
    assert cols["zone"].native_type == "VARCHAR(16) · tag" and cols["temperature"].data_type == "float"


async def test_describe_surfaces_server_error(conn: TDengineConnector) -> None:
    with pytest.raises(ValueError, match="does not exist"):
        await conn.describe_table("nope")


async def test_execute_caps_unlimited_select(conn: TDengineConnector) -> None:
    r = await conn.execute("SELECT * FROM shop.sensors", max_rows=2)
    assert r.row_count == 2 and r.truncated
    assert conn._client.calls[-1][1] == "SELECT * FROM (SELECT * FROM shop.sensors) LIMIT 3"
    await conn.execute("SELECT * FROM shop.sensors LIMIT 5")
    assert conn._client.calls[-1][1] == "SELECT * FROM shop.sensors LIMIT 5"
    await conn.execute_query("SHOW STABLES")
    assert conn._client.calls[-1][1] == "SHOW STABLES"


async def test_execute_refuses_before_any_request(conn: TDengineConnector) -> None:
    for bad in ("DROP DATABASE shop", "SELECT 1; DELETE FROM sensors", {"sql": "SELECT 1"}):
        with pytest.raises(ValueError):
            await conn.execute(bad)
    assert conn._client.calls == []


async def test_execute_surfaces_server_error(conn: TDengineConnector) -> None:
    with pytest.raises(ValueError, match="syntax error"):
        await conn.execute("SELECT bad LIMIT 1".replace(" LIMIT 1", ""))


async def test_read_rows_and_sample(conn: TDengineConnector) -> None:
    r = await conn.read_rows("sensors", 2, offset=4, order_by="temperature", order_dir="desc")
    assert r.row_count == 2
    assert conn._client.calls[-1][1] == "SELECT * FROM shop.sensors ORDER BY `temperature` DESC LIMIT 2 OFFSET 4"
    await conn.sample("sensors", 3)
    assert "ORDER BY `ts` ASC LIMIT 3 OFFSET 0" in conn._client.calls[-1][1]
    with pytest.raises(ValueError):
        await conn.read_rows("sensors", 2, order_by="nope")
    with pytest.raises(ValueError):
        await conn.read_rows("sensors", 2, order_dir="sideways")


async def test_count_rows(conn: TDengineConnector) -> None:
    assert await conn.count_rows("shop.sensors") == 42


async def test_analyze_numeric(conn: TDengineConnector) -> None:
    env = await conn.analyze_column("sensors", "temperature", where_clause="zone = 'cold'")
    assert env["row_count"] == 10 and env["null_count"] == 1 and env["min"] == 3.5 and env["stddev"] == 5.5
    assert env["top_values"] is None and "high cardinality" in env["top_values_skipped_reason"]
    assert any("WHERE zone = 'cold'" in sql for _, sql in conn._client.calls)


async def test_analyze_tag_top_values(conn: TDengineConnector) -> None:
    env = await conn.analyze_column("sensors", "zone", schema="shop")
    assert env["schema_type"] == "tag" and env["distinct_count"] == 3
    assert env["top_values"] == [{"value": "cold", "count": 5}, {"value": "ambient", "count": 3}]


async def test_analyze_where_clause_cannot_smuggle_a_write(conn: TDengineConnector) -> None:
    with pytest.raises(TDengineWriteRefused):
        await conn.analyze_column("sensors", "zone", where_clause="1=1; DROP DATABASE shop")
    with pytest.raises(ValueError):
        await conn.analyze_column("sensors", "nope")
    with pytest.raises(ValueError):
        await conn.analyze_column("sensors", "zone", top_n=500)


async def test_introspect_scope_hides_system_dbs() -> None:
    c = TDengineConnector({}, client=FakeClient())
    scope = await c.introspect_scope()
    assert [d["name"] for d in scope["databases"]] == ["shop"] and len(scope["objects"]) == 3


def test_helpers() -> None:
    assert ident("sensors") == "sensors"
    for bad in ("a b", "x;y", "", "1a"):
        with pytest.raises(ValueError):
            ident(bad)
    assert normal_type("INT UNSIGNED") == "integer" and normal_type("VARCHAR(16)") == "string"
    assert normal_type("TIMESTAMP") == "datetime" and normal_type("WEIRD") == "unknown" and normal_type("") == "unknown"
    assert plain(b"\x01") == "0x01"


def test_authoring_guidance_is_structural() -> None:
    assert TDengineConnector.authoring_guidance == AUTHORING_GUIDANCE
    for token in ("warehouse", "revenue", "QoQ", "EMEA", "region"):
        assert token not in AUTHORING_GUIDANCE
