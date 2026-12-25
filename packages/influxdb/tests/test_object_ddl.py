"""Object-browser DDL (`SupportsObjectDDL`) for InfluxDB.

InfluxDB is not SQL, so "DDL" is a definition document rendered as text: a
task's stored Flux script, or a bucket's retention/config block. Measurements
are schema-on-write and have no definition. These tests pin the protocol
satisfaction, that a non-DDL/unknown category is rejected *before* any client
call, that task and bucket DDL return their text, and that a missing object
raises — faking the InfluxDB client APIs the same way ``test_object_list.py``
does.
"""
from __future__ import annotations

import asyncio
from unittest.mock import MagicMock

import pytest

from datalic_db_core import SupportsObjectDDL
from datalic_influxdb import InfluxDBConnector


def _run(coro):
    return asyncio.run(coro)


def _connector(*, tasks=None, buckets=None):
    """Build a connector with faked tasks_api / buckets_api.

    ``tasks`` is a list of (name, flux) pairs; ``buckets`` a list of
    (name, description, retention_seconds_list) tuples. The query_api is faked
    too so an accidental Flux call would be observable (it must not happen for
    DDL).
    """
    c = InfluxDBConnector.__new__(InfluxDBConnector)
    c._bucket = "b"
    c._org = "myorg"

    client = MagicMock()

    task_objs = []
    for name, flux in tasks or []:
        t = MagicMock()
        t.name = name
        t.flux = flux
        task_objs.append(t)
    tasks_api = MagicMock()
    tasks_api.find_tasks = MagicMock(return_value=task_objs)
    client.tasks_api = MagicMock(return_value=tasks_api)

    bucket_objs = []
    for name, description, retentions in buckets or []:
        b = MagicMock()
        b.name = name
        b.description = description
        rules = []
        for secs in retentions:
            r = MagicMock()
            r.every_seconds = secs
            rules.append(r)
        b.retention_rules = rules
        bucket_objs.append(b)
    buckets_result = MagicMock(buckets=bucket_objs)
    buckets_api = MagicMock()
    buckets_api.find_buckets = MagicMock(return_value=buckets_result)
    client.buckets_api = MagicMock(return_value=buckets_api)

    query_api = MagicMock()
    query_api.query = MagicMock(side_effect=AssertionError("DDL must not run Flux"))
    client.query_api = MagicMock(return_value=query_api)

    c._client = client
    return c


class TestProtocolCompliance:
    def test_supports_object_ddl(self):
        conn = InfluxDBConnector({"org": "myorg", "bucket": "mybucket"})
        assert isinstance(conn, SupportsObjectDDL)


class TestRejectsNonDDLCategory:
    def test_measurement_category_raises_without_touching_client(self):
        c = _connector()
        with pytest.raises(ValueError, match="no DDL for object category: measurements"):
            _run(c.get_object_ddl("cpu", "measurements"))
        # Rejected before any client API was reached.
        assert not c._client.tasks_api.called
        assert not c._client.buckets_api.called

    def test_unknown_category_raises_without_touching_client(self):
        c = _connector()
        with pytest.raises(ValueError, match="no DDL for object category: bogus"):
            _run(c.get_object_ddl("x", "bogus"))
        assert not c._client.tasks_api.called
        assert not c._client.buckets_api.called


class TestTaskDDL:
    def test_returns_flux_script_verbatim(self):
        script = 'option task = {name: "downsample", every: 1h}\nfrom(bucket: "b")'
        c = _connector(tasks=[("downsample", script), ("other", "from(bucket: \"x\")")])
        assert _run(c.get_object_ddl("downsample", "tasks")) == script

    def test_missing_task_raises(self):
        c = _connector(tasks=[("downsample", "flux")])
        with pytest.raises(ValueError, match="task not found: gone"):
            _run(c.get_object_ddl("gone", "tasks"))

    def test_task_without_flux_raises(self):
        c = _connector(tasks=[("empty", "")])
        with pytest.raises(ValueError, match="task has no flux script: empty"):
            _run(c.get_object_ddl("empty", "tasks"))


class TestBucketDDL:
    def test_renders_retention_and_description_block(self):
        c = _connector(buckets=[("telemetry", "host metrics", [2592000])])
        ddl = _run(c.get_object_ddl("telemetry", "buckets"))
        assert ddl.startswith("BUCKET telemetry")
        assert "description: host metrics" in ddl
        assert "retention: 2592000s" in ddl

    def test_zero_retention_renders_infinite(self):
        c = _connector(buckets=[("forever", None, [0])])
        ddl = _run(c.get_object_ddl("forever", "buckets"))
        assert ddl.startswith("BUCKET forever")
        assert "retention: infinite" in ddl
        assert "description:" not in ddl  # no description -> no line

    def test_no_rules_renders_infinite(self):
        c = _connector(buckets=[("forever", None, [])])
        ddl = _run(c.get_object_ddl("forever", "buckets"))
        assert "retention: infinite" in ddl

    def test_missing_bucket_raises(self):
        c = _connector(buckets=[("telemetry", None, [3600])])
        with pytest.raises(ValueError, match="bucket not found: gone"):
            _run(c.get_object_ddl("gone", "buckets"))
