"""execute_scoped() — run a Flux pipeline with a policy-scoped measurement.

No live database: :meth:`execute` is stubbed on the instance to capture the
composed pipeline, following the test style of the other query-dispatch
tests. The guarantees pinned here:

- the scope stages are injected IMMEDIATELY AFTER the pipeline source
  (``from(bucket: "...") |> range(...)``) and BEFORE any user stage: first
  the measurement pin, then ONE filter stage AND-ing the scope predicates,
  then the ``keep`` column mask — exact placement, exact text;
- the measurement pin confines the bucket-wide stream to the scoped
  measurement, which is the conservative stance this driver takes: a
  governed read is always confined to its scoped measurement (a
  ``from(bucket:...)`` source reads every measurement in the bucket, and
  without the pin the stream-wide mask/filters would be wrong for other
  measurements' rows);
- empty user stages after the source are valid — the scope alone runs;
- write payloads (``to()``), multi-scoped-measurement queries, multi-source
  or non-canonical pipelines, non-`==` ``_measurement`` uses, ambiguous
  targets, malformed scopes, and non-string payloads are all refused
  before anything reaches the database (fail closed).
"""

from __future__ import annotations

import asyncio

import pytest

from datalic_db_core.read_only import ReadOnlyViolationError
from datalic_db_core import QueryResponse
from datalic_influxdb import InfluxDBConnector


# Scope exactly as apply_access_policy composes it: row-filter predicate
# first, then the field gate; keep = structural + carriers + visible.
SCOPE = {
    "measurement": "cpu",
    "filters": [
        'r["tenant_id"] == "t-42"',
        'contains(value: r._field, set: ["usage_user", "region"])',
    ],
    "keep": [
        "_start", "_stop", "_field", "_time", "_value", "_measurement",
        "usage_user", "region",
    ],
}

# Keyed by the LISTED name — list_tables returns <bucket>.<measurement>.
SCOPES = {"metrics.cpu": SCOPE}

MEM_SCOPE = {
    "measurement": "mem",
    "filters": ['contains(value: r._field, set: ["used_percent"])'],
    "keep": ["_start", "_stop", "_field", "_time", "_value", "_measurement",
             "used_percent"],
}

PIN = '\n  |> filter(fn: (r) => r._measurement == "cpu")'
FILTER = (
    '\n  |> filter(fn: (r) => (r["tenant_id"] == "t-42") and '
    '(contains(value: r._field, set: ["usage_user", "region"])))'
)
KEEP = (
    '\n  |> keep(columns: ["_start", "_stop", "_field", "_time", "_value", '
    '"_measurement", "usage_user", "region"])'
)


def _conn(cap: dict) -> InfluxDBConnector:
    c = InfluxDBConnector({"org": "my-org", "bucket": "metrics"})

    async def _capture(query, max_rows=1000, **kwargs):
        cap["query"] = query
        cap["max_rows"] = max_rows
        return QueryResponse(
            columns=[], rows=[], row_count=0, database_type="influxdb"
        )

    c.execute = _capture
    return c


def _run(cap: dict, query, scopes=SCOPES, max_rows: int = 1000):
    return asyncio.run(
        _conn(cap).execute_scoped(query, scopes, max_rows=max_rows)
    )


# --- Composition: exact stages, exact placement ---


def test_scope_injected_after_source_before_user_stages():
    cap: dict = {}
    _run(
        cap,
        'from(bucket: "metrics") |> range(start: -1h) '
        '|> filter(fn: (r) => r._measurement == "cpu") |> mean()',
    )
    assert cap["query"] == (
        'from(bucket: "metrics") |> range(start: -1h)'
        + PIN + FILTER + KEEP
        + ' |> filter(fn: (r) => r._measurement == "cpu") |> mean()'
    )


def test_multiline_pipeline_is_composed_at_the_range_stage():
    cap: dict = {}
    _run(
        cap,
        'from(bucket: "metrics")\n'
        "  |> range(start: -30d, stop: now())\n"
        '  |> filter(fn: (r) => r["_measurement"] == "cpu")',
    )
    assert cap["query"] == (
        'from(bucket: "metrics")\n  |> range(start: -30d, stop: now())'
        + PIN + FILTER + KEEP
        + '\n  |> filter(fn: (r) => r["_measurement"] == "cpu")'
    )


def test_empty_user_stages_after_source_are_valid():
    """A bare source with a single scope still runs, scope-only: the pin
    defines the target, so the read stays governed and confined."""
    cap: dict = {}
    _run(cap, 'from(bucket: "metrics") |> range(start: -1h)')
    assert cap["query"] == (
        'from(bucket: "metrics") |> range(start: -1h)' + PIN + FILTER + KEEP
    )


def test_scope_matches_bare_measurement_name_key():
    cap: dict = {}
    _run(
        cap,
        'from(bucket: "metrics") |> range(start: -1h) '
        '|> filter(fn: (r) => r._measurement == "cpu")',
        scopes={"cpu": SCOPE},
    )
    assert PIN in cap["query"]
    assert KEEP in cap["query"]


def test_max_rows_is_passed_through():
    cap: dict = {}
    _run(
        cap,
        'from(bucket: "metrics") |> range(start: -1h) '
        '|> filter(fn: (r) => r._measurement == "cpu")',
        max_rows=7,
    )
    assert cap["max_rows"] == 7


def test_only_the_mentioned_scope_applies_when_others_exist():
    """Two scoped measurements, query reads one: that scope composes; the
    pin guarantees the other scoped measurement's rows never flow."""
    cap: dict = {}
    _run(
        cap,
        'from(bucket: "metrics") |> range(start: -1h) '
        '|> filter(fn: (r) => r._measurement == "cpu")',
        scopes={"metrics.cpu": SCOPE, "metrics.mem": MEM_SCOPE},
    )
    assert PIN in cap["query"]
    assert "used_percent" not in cap["query"]


# --- Refusals (fail closed, nothing reaches the database) ---


def test_write_stage_is_refused():
    cap: dict = {}
    with pytest.raises(ReadOnlyViolationError):
        _run(
            cap,
            'from(bucket: "metrics") |> range(start: -1h) '
            '|> filter(fn: (r) => r._measurement == "cpu") '
            '|> to(bucket: "out")',
        )
    assert "query" not in cap


def test_non_string_payload_is_refused():
    with pytest.raises(ValueError, match="Flux query string"):
        _run({}, {"measurement": "cpu"})


def test_two_scoped_measurements_in_one_query_are_refused():
    with pytest.raises(ValueError, match="multiple scoped measurements"):
        _run(
            {},
            'from(bucket: "metrics") |> range(start: -1h) '
            '|> filter(fn: (r) => r._measurement == "cpu" or '
            'r._measurement == "mem")',
            scopes={"metrics.cpu": SCOPE, "metrics.mem": MEM_SCOPE},
        )


def test_unmentioned_target_with_multiple_scopes_is_ambiguous():
    with pytest.raises(ValueError, match="ambiguous"):
        _run(
            {},
            'from(bucket: "metrics") |> range(start: -1h)',
            scopes={"metrics.cpu": SCOPE, "metrics.mem": MEM_SCOPE},
        )


def test_multiple_from_sources_are_refused():
    with pytest.raises(ValueError, match="exactly one"):
        _run(
            {},
            'a = from(bucket: "metrics") |> range(start: -1h)\n'
            'b = from(bucket: "metrics") |> range(start: -1h)\n'
            "union(tables: [a, b]) "
            '|> filter(fn: (r) => r._measurement == "cpu")',
        )


def test_pipeline_not_starting_at_the_source_is_refused():
    with pytest.raises(ValueError, match="unclassifiable"):
        _run(
            {},
            'x = from(bucket: "metrics") |> range(start: -1h) '
            '|> filter(fn: (r) => r._measurement == "cpu")',
        )


def test_missing_range_stage_is_refused():
    with pytest.raises(ValueError, match="unclassifiable"):
        _run(
            {},
            'from(bucket: "metrics") '
            '|> filter(fn: (r) => r._measurement == "cpu")',
        )


def test_non_equality_measurement_use_is_refused():
    with pytest.raises(ValueError, match="_measurement"):
        _run(
            {},
            'from(bucket: "metrics") |> range(start: -1h) '
            '|> filter(fn: (r) => r._measurement != "cpu")',
        )


def test_regex_measurement_match_is_refused():
    with pytest.raises(ValueError, match="_measurement"):
        _run(
            {},
            'from(bucket: "metrics") |> range(start: -1h) '
            "|> filter(fn: (r) => r._measurement =~ /cpu/)",
        )


def test_comparison_to_another_measurement_is_refused():
    """The scope covers one measurement; a pipeline that filters for a
    different one would be silently emptied by the pin — refuse loudly
    instead of returning a misleading empty result."""
    with pytest.raises(ValueError, match="confined"):
        _run(
            {},
            'from(bucket: "metrics") |> range(start: -1h) '
            '|> filter(fn: (r) => r._measurement == "mem" '
            'and r.host == "cpu")',
        )


@pytest.mark.parametrize(
    "scope",
    [
        "not-a-dict",
        {},
        {"filters": [], "keep": ["_time"]},                       # no measurement
        {"measurement": "cpu", "keep": ["_time"]},                # no filters
        {"measurement": "cpu", "filters": []},                    # no keep
        {"measurement": "cpu", "filters": [], "keep": []},        # empty keep
        {"measurement": "cpu", "filters": [1], "keep": ["_time"]},
        {"measurement": "cpu", "filters": [], "keep": ['ti"me']},  # unquotable
        {"measurement": 'c"pu', "filters": [], "keep": ["_time"]},
    ],
)
def test_malformed_scope_is_refused(scope):
    with pytest.raises(ValueError, match="malformed scope"):
        _run(
            {},
            'from(bucket: "metrics") |> range(start: -1h) '
            '|> filter(fn: (r) => r._measurement == "cpu")',
            scopes={"metrics.cpu": scope},
        )
