"""Object-browser search (`SupportsObjectSearch`) for InfluxDB.

InfluxDB has no SQL catalog, so search scans bucket names (buckets API), task
names (tasks API), and measurement names (Flux ``schema.measurements`` in the
default bucket) for a case-insensitive substring, then defers ranking to the
shared dialect-agnostic ``rank_object_matches``. These tests pin protocol
satisfaction, that each source maps to the right category, that internal
buckets are skipped, that an unavailable tasks API does not break search, that
results rank across sources, and that the final limit caps the result. The
client APIs are faked the same way ``test_object_list.py`` does.
"""
from __future__ import annotations

import asyncio
from unittest.mock import MagicMock

from datalic_db_core import MATCH_EXACT, SupportsObjectSearch
from datalic_influxdb import InfluxDBConnector


def _run(coro):
    return asyncio.run(coro)


def _connector(*, bucket_names=(), task_names=None, measurement_names=()):
    """Build a connector with faked buckets_api / tasks_api / query_api.

    ``task_names=None`` simulates a tasks API that raises (no task-read scope).
    """
    c = InfluxDBConnector.__new__(InfluxDBConnector)
    c._bucket = "b"
    c._org = "myorg"

    client = MagicMock()

    bucket_objs = []
    for n in bucket_names:
        b = MagicMock()
        b.name = n
        bucket_objs.append(b)
    buckets_result = MagicMock(buckets=bucket_objs)
    buckets_api = MagicMock()
    buckets_api.find_buckets = MagicMock(return_value=buckets_result)
    client.buckets_api = MagicMock(return_value=buckets_api)

    tasks_api = MagicMock()
    if task_names is None:
        tasks_api.find_tasks = MagicMock(side_effect=RuntimeError("no task scope"))
    else:
        task_objs = []
        for n in task_names:
            t = MagicMock()
            t.name = n
            task_objs.append(t)
        tasks_api.find_tasks = MagicMock(return_value=task_objs)
    client.tasks_api = MagicMock(return_value=tasks_api)

    records = [MagicMock(get_value=MagicMock(return_value=n)) for n in measurement_names]
    tables_out = [MagicMock(records=records)]
    query_api = MagicMock()
    query_api.query = MagicMock(return_value=tables_out)
    client.query_api = MagicMock(return_value=query_api)

    c._client = client
    return c


def test_connector_satisfies_protocol():
    assert isinstance(_connector(), SupportsObjectSearch)


def test_maps_each_source_to_its_category():
    c = _connector(
        bucket_names=["cpu_bucket"],
        task_names=["cpu_downsample"],
        measurement_names=["cpu"],
    )
    hits = _run(c.search_objects("cpu"))
    by_name = {h.name: h.category for h in hits}
    assert by_name == {
        "cpu_bucket": "buckets",
        "cpu_downsample": "tasks",
        "cpu": "measurements",
    }
    # Measurement hit is scoped to the connection's default bucket.
    meas = next(h for h in hits if h.category == "measurements")
    assert meas.namespace == "b"


def test_substring_match_is_case_insensitive():
    c = _connector(bucket_names=["Telemetry"], measurement_names=["CPU_load"])
    hits = _run(c.search_objects("cpu"))
    assert [h.name for h in hits] == ["CPU_load"]


def test_skips_internal_underscore_buckets():
    c = _connector(bucket_names=["_monitoring", "_tasks", "_meta_store"])
    # Substring "m" matches all three names, but the reserved/underscore ones
    # are excluded from search just as they are from the tree.
    hits = _run(c.search_objects("m"))
    assert hits == []


def test_tasks_api_unavailable_does_not_break_search():
    c = _connector(bucket_names=["metrics"], task_names=None, measurement_names=["mem"])
    hits = _run(c.search_objects("m"))
    by_name = {h.name: h.category for h in hits}
    assert by_name == {"metrics": "buckets", "mem": "measurements"}


def test_results_are_ranked_across_sources():
    # An exact measurement match should outrank a substring bucket match.
    c = _connector(
        bucket_names=["status_bucket"],
        measurement_names=["status"],
    )
    hits = _run(c.search_objects("status"))
    assert hits[0].name == "status"
    assert hits[0].meta["match"] == MATCH_EXACT


def test_limit_caps_final_result():
    c = _connector(measurement_names=[f"cpu_{i}" for i in range(20)])
    hits = _run(c.search_objects("cpu", limit=5))
    assert len(hits) == 5
