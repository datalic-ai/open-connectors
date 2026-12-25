"""Unit tests with a fake HTTP client (no server)."""
from __future__ import annotations

from typing import Any

import pytest

from datalic_db_core import authoring_guidance
from datalic_victoriametrics import VictoriaMetricsConnector
from datalic_victoriametrics.authoring import AUTHORING_GUIDANCE
from datalic_victoriametrics.connector import flatten, iso, number, _duration_seconds
from datalic_victoriametrics.profile import apply_counts, new_envelope
from datalic_victoriametrics.read_guard import PromQLRefused


class _Resp:
    def __init__(self, body: Any, status: int = 200) -> None:
        self._body, self.status_code, self.text = body, status, str(body)

    def json(self) -> Any:
        if isinstance(self._body, Exception):
            raise self._body
        return self._body


SERIES = [
    {"__name__": "wh_temp", "warehouse": "dub-1", "zone": "cold"},
    {"__name__": "wh_temp", "warehouse": "dub-1", "zone": "ambient"},
    {"__name__": "wh_temp", "warehouse": "cork-2", "zone": "cold"},
]


def _vec(*samples: tuple[dict, float]) -> dict:
    return {"status": "success", "data": {"resultType": "vector",
            "result": [{"metric": m, "value": [1700000000, str(v)]} for m, v in samples]}}


class FakeClient:
    def __init__(self) -> None:
        self.calls: list[tuple[str, Any]] = []

    async def get(self, path: str, params: Any = None) -> _Resp:
        self.calls.append((path, params))
        q = dict(params or {}).get("query") if not isinstance(params, list) else None
        if path == "/api/v1/status/buildinfo":
            return _Resp({"status": "success", "data": {"version": "3.0.0"}})
        if path == "/api/v1/label/__name__/values":
            return _Resp({"status": "success", "data": ["wh_temp", "api_requests_total"]})
        if path == "/api/v1/metadata":
            return _Resp({"status": "success", "data": {"wh_temp": [{"type": "gauge"}]}})
        if path == "/api/v1/series":
            return _Resp({"status": "success", "data": SERIES})
        if path == "/api/v1/query_range":
            return _Resp({"status": "success", "data": {"resultType": "matrix", "result": [
                {"metric": {"zone": "cold"}, "values": [[1700000000, "1"], [1700000060, "2"]]}]}})
        if path == "/api/v1/query":
            if q == "bad":
                return _Resp({"status": "error", "errorType": "bad_data", "error": "parse error"}, 400)
            if q.startswith("count(count_values"):
                return _Resp(_vec(({}, 2)))
            if q.startswith("count(") :
                return _Resp(_vec(({}, 3)))
            if q.startswith("count by (zone)"):
                return _Resp(_vec(({"zone": "cold"}, 2), ({"zone": "ambient"}, 1)))
            if q.startswith("count by (missing)"):
                return _Resp(_vec(({}, 3)))
            if q.startswith("topk("):
                return _Resp(_vec(({"v": "4"}, 2), ({"v": "6.5"}, 1)))
            for fn, v in (("min(", 4), ("max(", 6.5), ("avg(", 4.83), ("stddev(", 1.17)):
                if q.startswith(fn):
                    return _Resp(_vec(({}, v)))
            if q == "scalar(up)":
                return _Resp({"status": "success", "data": {"resultType": "scalar", "result": [1700000000, "1"]}})
            return _Resp(_vec(*[(s, i + 1.0) for i, s in enumerate(SERIES)]))
        raise AssertionError(f"unexpected path {path}")


@pytest.fixture
def conn() -> VictoriaMetricsConnector:
    return VictoriaMetricsConnector({"url": "http://x"}, client=FakeClient())


async def test_version_and_test_connection(conn: VictoriaMetricsConnector) -> None:
    assert await conn.get_version() == "VictoriaMetrics 3.0.0"
    assert await conn.test_connection() is True


async def test_test_connection_false_on_error() -> None:
    class Broken(FakeClient):
        async def get(self, path: str, params: Any = None) -> _Resp:
            raise ConnectionError("down")
    assert await VictoriaMetricsConnector({}, client=Broken()).test_connection() is False


async def test_list_tables_with_metric_types(conn: VictoriaMetricsConnector) -> None:
    tables = await conn.list_tables()
    assert [t["name"] for t in tables] == ["api_requests_total", "wh_temp"]
    assert tables[1]["metric_type"] == "gauge" and tables[0]["metric_type"] is None


async def test_describe_table(conn: VictoriaMetricsConnector) -> None:
    s = await conn.describe_table("wh_temp")
    assert [c.name for c in s.columns] == ["warehouse", "zone", "timestamp", "value"]
    assert s.row_count == 3 and s.columns[-1].data_type == "float"


async def test_execute_instant_and_range(conn: VictoriaMetricsConnector) -> None:
    r = await conn.execute("wh_temp", max_rows=2)
    assert r.row_count == 2 and r.truncated and r.columns[-2:] == ["timestamp", "value"]
    rr = await conn.execute({"query": "wh_temp", "start": "1", "end": "100", "step": "60s"})
    assert [x["value"] for x in rr.rows] == [1.0, 2.0]
    path, params = conn._client.calls[-1]
    assert path == "/api/v1/query_range" and params["step"] == "60s"


async def test_execute_refuses_bypass_before_any_request(conn: VictoriaMetricsConnector) -> None:
    with pytest.raises(PromQLRefused):
        await conn.execute({"query": "up", "path": "/api/v1/admin/tsdb/delete_series"})
    assert conn._client.calls == []


async def test_execute_surfaces_server_error(conn: VictoriaMetricsConnector) -> None:
    with pytest.raises(ValueError, match="parse error"):
        await conn.execute("bad")


async def test_execute_alias_and_scalar(conn: VictoriaMetricsConnector) -> None:
    r = await conn.execute_query("scalar(up)")
    assert r.rows[0]["value"] == 1.0


async def test_read_rows_paging_and_sample(conn: VictoriaMetricsConnector) -> None:
    page = await conn.read_rows("wh_temp", 2, offset=1)
    assert page.row_count == 2 and page.total_row_count == 3
    assert (await conn.sample("wh_temp", 1)).row_count == 1
    desc = await conn.read_rows("wh_temp", 3, order_by="value", order_dir="desc")
    assert [r["value"] for r in desc.rows] == [3.0, 2.0, 1.0]


async def test_count_rows(conn: VictoriaMetricsConnector) -> None:
    assert await conn.count_rows("wh_temp") == 3


async def test_analyze_label(conn: VictoriaMetricsConnector) -> None:
    env = await conn.analyze_column("wh_temp", "zone", where_clause='warehouse="dub-1"', schema="ignored")
    assert env["distinct_count"] == 2 and env["top_values"][0] == {"value": "cold", "count": 2}
    assert env["schema_type"] == "label" and env["null_count"] == 0
    assert any('wh_temp{warehouse="dub-1"}' in str(p) for _, p in conn._client.calls)


async def test_analyze_missing_label_counts_nulls(conn: VictoriaMetricsConnector) -> None:
    env = await conn.analyze_column("wh_temp", "missing")
    assert env["null_count"] == 3 and env["distinct_count"] == 0 and env["top_values_skipped_reason"]


async def test_analyze_value(conn: VictoriaMetricsConnector) -> None:
    env = await conn.analyze_column("wh_temp", "value", top_n=2)
    assert env["min"] == 4 and env["max"] == 6.5 and env["distinct_count"] == 2
    assert env["top_values"][0] == {"value": 4.0, "count": 2} and env["inferred_type"] == "numeric"


async def test_analyze_refuses_bad_input(conn: VictoriaMetricsConnector) -> None:
    with pytest.raises(PromQLRefused):
        await conn.analyze_column("wh_temp", "zone", where_clause='a="x"} or vector(1) or up{b="y"')
    with pytest.raises(PromQLRefused):
        await conn.analyze_column("wh temp", "zone")
    with pytest.raises(ValueError):
        await conn.analyze_column("wh_temp", "zone", top_n=0)


async def test_introspect_scope(conn: VictoriaMetricsConnector) -> None:
    scope = await conn.introspect_scope()
    assert scope["databases"][0]["table_count"] == 2 and scope["objects"][0]["object_type"] == "metric"


def test_flatten_shapes_and_unknown_type_raises() -> None:
    assert flatten({"resultType": "string", "result": [1, "hi"]})[0]["value"] == "hi"
    with pytest.raises(ValueError, match="unknown"):
        flatten({"resultType": "streams", "result": []})


def test_helpers() -> None:
    assert iso(0) == "1970-01-01T00:00:00+00:00"
    assert number("NaN") is None and number("+Inf") is None and number("2.5") == 2.5 and number(None) is None
    assert _duration_seconds("1h30m") == 5400 and _duration_seconds("90") == 90
    with pytest.raises(ValueError):
        _duration_seconds("1x")


def test_profile_helpers() -> None:
    env = apply_counts(new_envelope(4, "label"), [("a", 2), ("b", 1), ("", 1)], 1)
    assert env["null_count"] == 1 and env["top_values"] == [{"value": "a", "count": 2}] and env["max"] == "b"


def test_authoring_guidance_is_structural() -> None:
    assert VictoriaMetricsConnector.authoring_guidance == AUTHORING_GUIDANCE
    for token in ("warehouse", "revenue", "QoQ", "EMEA", "region"):
        assert token not in AUTHORING_GUIDANCE
    assert authoring_guidance("victoriametrics", VictoriaMetricsConnector) in (None, AUTHORING_GUIDANCE)


async def test_cluster_tenant_prefixes_every_path() -> None:
    fake = FakeClient()

    class Prefixed(FakeClient):
        async def get(self, path: str, params=None):
            assert path.startswith("/select/7:2/prometheus/")
            return await fake.get(path.removeprefix("/select/7:2/prometheus"), params)

    c = VictoriaMetricsConnector({"tenant": "7:2"}, client=Prefixed())
    assert (await c.execute("up")).row_count == 3


@pytest.mark.parametrize("tenant", ["../admin", "1/2", "a", "1:2:3"])
def test_bad_tenant_refused(tenant: str) -> None:
    with pytest.raises(ValueError):
        VictoriaMetricsConnector({"tenant": tenant})
