"""Object-browser catalog (`SupportsObjectList`) for InfluxDB.

InfluxDB is a time-series store, so its top-level taxonomy is buckets /
measurements / tasks (tags & fields are children of a measurement, surfaced
elsewhere). These tests pin the category set, the unknown-category guard, and
that each lister hits the right InfluxDB client API / Flux query — faking the
client APIs and the query_api the same way ``test_query_browse.py`` does.
"""
from __future__ import annotations

import asyncio
from unittest.mock import MagicMock

import pytest

from datalic_db_core import DbObject, SupportsObjectList
from datalic_influxdb import InfluxDBConnector


def _run(coro):
    return asyncio.run(coro)


def _fake_measurement_query(names):
    """A query_api().query() that returns ``schema.measurements`` rows.

    Each measurement name comes back in the ``_value`` column, mirrored here as
    ``record.get_value()`` on a single fake table.
    """
    records = [MagicMock(get_value=MagicMock(return_value=n)) for n in names]
    tables_out = [MagicMock(records=records)]
    captured: dict = {}

    def fake_query(flux, org=None):
        captured["q"] = flux
        captured["org"] = org
        return tables_out

    query_api = MagicMock()
    query_api.query = MagicMock(side_effect=fake_query)
    return query_api, captured


def _connector(*, bucket_names=(), measurement_names=(), task_names=None):
    """Build a connector with faked buckets_api / tasks_api / query_api.

    ``task_names=None`` simulates a tasks API that raises (no task-read scope).
    """
    c = InfluxDBConnector.__new__(InfluxDBConnector)
    c._bucket = "b"
    c._org = "myorg"

    client = MagicMock()

    # buckets_api().find_buckets().buckets -> [obj.name, ...]
    bucket_objs = [MagicMock(name=n) for n in bucket_names]
    # MagicMock(name=...) sets the mock's repr name, not a .name attr — set it.
    for obj, n in zip(bucket_objs, bucket_names):
        obj.name = n
    buckets_result = MagicMock(buckets=bucket_objs)
    buckets_api = MagicMock()
    buckets_api.find_buckets = MagicMock(return_value=buckets_result)
    client.buckets_api = MagicMock(return_value=buckets_api)

    # tasks_api().find_tasks() -> [obj.name, ...] or raises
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

    query_api, captured = _fake_measurement_query(measurement_names)
    client.query_api = MagicMock(return_value=query_api)

    c._client = client
    return c, captured


class TestProtocolCompliance:
    def test_supports_object_list(self):
        conn = InfluxDBConnector({"org": "myorg", "bucket": "mybucket"})
        assert isinstance(conn, SupportsObjectList)

    def test_category_keys_are_buckets_measurements_tasks(self):
        c, _ = _connector()
        cats = _run(c.list_object_categories())
        assert [cat.key for cat in cats] == ["buckets", "measurements", "tasks"]

    def test_unknown_category_raises(self):
        c, _ = _connector()
        with pytest.raises(ValueError, match="unknown object category: bogus"):
            _run(c.list_objects("bogus"))


class TestListBuckets:
    def test_skips_internal_underscore_buckets(self):
        c, _ = _connector(bucket_names=["telemetry", "_monitoring", "_tasks", "metrics"])
        objs = _run(c.list_objects("buckets"))
        assert all(isinstance(o, DbObject) for o in objs)
        assert [o.name for o in objs] == ["telemetry", "metrics"]
        assert {o.native_type for o in objs} == {"BUCKET"}


class TestListMeasurements:
    def test_runs_schema_measurements_scoped_to_bucket(self):
        c, captured = _connector(measurement_names=["mem", "cpu"])
        objs = _run(c.list_objects("measurements"))
        # Sorted, scoped to the connection's default bucket "b".
        assert [o.name for o in objs] == ["cpu", "mem"]
        assert {o.namespace for o in objs} == {"b"}
        assert {o.native_type for o in objs} == {"MEASUREMENT"}
        assert 'schema.measurements(bucket: "b")' in captured["q"]
        assert captured["org"] == "myorg"

    def test_namespace_overrides_default_bucket(self):
        c, captured = _connector(measurement_names=["disk"])
        objs = _run(c.list_objects("measurements", namespace="other"))
        assert 'schema.measurements(bucket: "other")' in captured["q"]
        assert objs[0].namespace == "other"


class TestListTasks:
    def test_returns_task_names(self):
        c, _ = _connector(task_names=["downsample_cpu", "alert_disk"])
        objs = _run(c.list_objects("tasks"))
        assert [o.name for o in objs] == ["downsample_cpu", "alert_disk"]
        assert {o.native_type for o in objs} == {"TASK"}

    def test_tasks_api_unavailable_returns_empty(self):
        c, _ = _connector(task_names=None)
        assert _run(c.list_objects("tasks")) == []
