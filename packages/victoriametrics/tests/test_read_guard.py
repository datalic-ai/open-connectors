"""Read-guard corpus: allowed PromQL reads and refused bypass attempts."""
from __future__ import annotations

import pytest

from datalic_victoriametrics.read_guard import (
    ALLOWED_ENDPOINTS,
    MAX_QUERY_CHARS,
    PromQLRefused,
    check_label_name,
    check_matchers,
    check_metric_name,
    check_promql,
    check_request,
    endpoint_path,
)

ALLOWED = [
    "up",
    'warehouse_temperature_celsius{warehouse="dub-1", zone=~"cold.*"}',
    "sum by (route) (rate(api_requests_total[5m]))",
    "histogram_quantile(0.95, sum by (le, route) (rate(api_request_duration_seconds_bucket[5m])))",
    "avg_over_time(warehouse_humidity_percent[1h] offset 1d)",
    "max_over_time(up[10m:1m])",
    "rate(x[5m] @ 1700000000)",
    'label_replace(up, "dst", "$1", "src", "(.*)")',
    'up{job!="x"} > bool 0',
    "topk(3, count by (job) (up))",
    "1 + 2 * 3 ^ 2 % 4",
    "# a comment\nup",
    "up `ignored`",
    'up{instance="a;b|c&d"}',  # punctuation inside a string literal is data
    "-up",
    "WITH (cold = warehouse_temperature_celsius{zone=\"cold\"}) avg(cold)",
    "histogram_quantiles(\"phi\", 0.5, 0.95, sum(rate(api_request_duration_seconds_bucket[5m])) by (le))",
    "rate(api_requests_total[5m]) keep_metric_names",
]

REFUSED = [
    "",
    "   ",
    "# only a comment",
    "up)",
    "(up",
    "up{job=\"x\"",
    "sum(rate(x[5m)])",
    'up{job="unterminated}',
    "up; drop",
    "up | cat /etc/passwd",
    "up & up",
    "up\x00",
    'up{job="a\x01b"}',
    "up\\",
    "$(curl evil)",
    "up?query=x",
    "up'",
    "x" * (MAX_QUERY_CHARS + 1),
]


@pytest.mark.parametrize("expr", ALLOWED)
def test_allowed_reads(expr: str) -> None:
    assert check_promql(expr)


@pytest.mark.parametrize("expr", REFUSED)
def test_refused_expressions(expr: str) -> None:
    with pytest.raises(PromQLRefused):
        check_promql(expr)


def test_admin_path_as_query_is_only_ever_an_expression() -> None:
    """A path-looking string is lexed as PromQL text and sent to /query, never used as a URL."""
    try:
        check_promql("/api/v1/admin/tsdb/delete_series")
    except PromQLRefused:
        pass
    assert all(p.startswith("/api/v1/") and "admin" not in p for p in ALLOWED_ENDPOINTS.values())


@pytest.mark.parametrize("bad", [None, 3, b"up", ["up"], True])
def test_non_string_queries_refused(bad: object) -> None:
    with pytest.raises(PromQLRefused):
        check_promql(bad)


def test_request_shapes() -> None:
    assert check_request("up") == {"kind": "instant", "query": "up"}
    assert check_request({"query": "up", "time": 1700000000})["time"] == "1700000000"
    r = check_request({"query": "up", "start": "2026-11-01T00:00:00Z", "end": "2026-11-01T01:00:00Z", "step": "1m"})
    assert r["kind"] == "range" and r["step"] == "1m"


@pytest.mark.parametrize("req", [
    {"query": "up", "path": "/api/v1/admin/tsdb/delete_series"},
    {"query": "up", "endpoint": "admin"},
    {"query": "up", "method": "POST"},
    {"query": "up", "match[]": "up"},
    {"query": "up", "start": "1", "end": "2"},
    {"query": "up", "start": "1", "end": "2", "step": "1m", "time": "3"},
    {"query": "up", "time": "yesterday"},
    {"query": "up", "time": True},
    {"query": "up", "start": "1", "end": "2", "step": "1 m"},
    {"query": "up", "start": "1", "end": "2", "step": "1m&x=y"},
    {"query": "up; x"},
    {"time": "1"},
    ["up"],
    42,
])
def test_request_bypass_refused(req: object) -> None:
    with pytest.raises(PromQLRefused):
        check_request(req)


def test_endpoint_allowlist() -> None:
    assert endpoint_path("query") == "/api/v1/query"
    assert endpoint_path("label_values", "__name__") == "/api/v1/label/__name__/values"
    for bad in ("admin", "delete_series", "snapshot", "write", "import", "../query", "quit", "reload"):
        with pytest.raises(PromQLRefused):
            endpoint_path(bad)
    for bad_label in ("../../admin", "a/b", "", None, "x?y"):
        with pytest.raises(PromQLRefused):
            endpoint_path("label_values", bad_label)


def test_names_and_matchers() -> None:
    assert check_metric_name("ns:metric_total") == "ns:metric_total"
    assert check_label_name("zone") == "zone"
    assert check_matchers('a="x", b=~"y.*"') == 'a="x", b=~"y.*"'
    for bad in ("1abc", "a-b", "a{b}", ""):
        with pytest.raises(PromQLRefused):
            check_metric_name(bad)
    with pytest.raises(PromQLRefused):
        check_label_name("a:b")
    for bad in ('a="x"} or vector(1) or up{b="y"', "a=x", 'a="x",', 'a="x" b="y"', ""):
        with pytest.raises(PromQLRefused):
            check_matchers(bad)
