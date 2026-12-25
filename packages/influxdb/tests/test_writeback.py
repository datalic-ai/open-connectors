"""Tests for InfluxDB write-back (stubbed influxdb-client)."""

from __future__ import annotations

import asyncio
import sys
import types

import pytest


# Inject a minimal fake influxdb_client.Point before importing writeback module
if "influxdb_client" not in sys.modules:
    class _Point:
        # Mirror the real influxdb_client.Point internals: the measurement
        # lives in ``_name`` (not ``_m``). When influxdb_client is already
        # imported in a shared environment the real Point is used instead of
        # this fake, so the attribute the tests read must match the real one.
        def __init__(self, measurement):
            self._name = measurement
            self._tags = {}
            self._fields = {}
            self._time = None

        def tag(self, k, v):
            self._tags[k] = v
            return self

        def field(self, k, v):
            self._fields[k] = v
            return self

        def time(self, t):
            self._time = t
            return self

        def __repr__(self):
            return f"Point({self._name}, tags={self._tags}, fields={self._fields}, time={self._time})"

    mod = types.ModuleType("influxdb_client")
    mod.Point = _Point  # type: ignore[attr-defined]
    sys.modules["influxdb_client"] = mod


from datalic_influxdb.writeback import InfluxDbWriteMixin, WriteTargetSpec  # noqa: E402


def run(coro):
    return asyncio.run(coro)


class StubFluxRecord:
    pass


class StubFluxTable:
    def __init__(self, records):
        self.records = records


class StubQueryApi:
    def __init__(self, client):
        self._c = client

    def query(self, flux):
        self._c.queries.append(flux)
        if "|> to(bucket" in flux:
            # snapshot happened
            self._c.snapshots.append(flux)
            return []
        if "|> limit(n: 1)" in flux:
            # existence check
            if self._c.has_data:
                return [StubFluxTable([StubFluxRecord()])]
            return [StubFluxTable([])]
        return []


class StubWriteApi:
    def __init__(self, client):
        self._c = client

    def write(self, bucket, record):
        self._c.written_points.extend(record)

    def close(self):
        pass


class StubDeleteApi:
    def __init__(self, client):
        self._c = client

    def delete(self, start, stop, predicate, bucket):
        self._c.deletes.append((bucket, predicate))
        self._c.has_data = False


class StubClient:
    def __init__(self, has_data=False):
        self.queries: list[str] = []
        self.snapshots: list[str] = []
        self.written_points: list = []
        self.deletes: list = []
        self.has_data = has_data

    def query_api(self):
        return StubQueryApi(self)

    def write_api(self):
        return StubWriteApi(self)

    def delete_api(self):
        return StubDeleteApi(self)


class Harness(InfluxDbWriteMixin):
    def __init__(self, has_data=False):
        self._client = StubClient(has_data)


class TestInfluxDbWriteBack:
    def test_supports(self):
        assert Harness().supports_write() == {"new", "replace", "in_place"}

    def test_new_write_points(self):
        h = Harness()
        target = WriteTargetSpec(
            schema="mybucket", table="temp",
            columns=(("time", "timestamp"), ("host", "string"), ("value", "float")),
            options={"tag_columns": ["host"]},
        )
        res = run(h.write_new(target, [{"time": "2024-01-01T00:00:00Z", "host": "a", "value": 1.0}]))
        assert res.rows_written == 1
        assert len(h._client.written_points) == 1
        p = h._client.written_points[0]
        assert p._name == "temp"
        assert p._tags == {"host": "a"}
        assert p._fields == {"value": 1.0}

    def test_new_requires_bucket(self):
        h = Harness()
        with pytest.raises(ValueError, match="target.schema"):
            run(h.write_new(
                WriteTargetSpec(table="t", columns=(("v", "integer"),)),
                [{"v": 1}],
            ))

    def test_new_existing_fails(self):
        h = Harness(has_data=True)
        target = WriteTargetSpec(
            schema="b", table="t", columns=(("v", "integer"),)
        )
        with pytest.raises(ValueError, match="already exists"):
            run(h.write_new(target, [{"v": 1}]))

    def test_replace_snapshots(self):
        h = Harness(has_data=True)
        target = WriteTargetSpec(
            schema="b", table="t", columns=(("v", "integer"),)
        )
        res = run(h.write_replace(target, [{"v": 1}]))
        assert res.backup is not None
        assert "bak_" in res.backup.identifier
        assert len(h._client.snapshots) == 1
        assert len(h._client.deletes) == 1

    def test_replace_without_backup_deletes(self):
        h = Harness(has_data=True)
        target = WriteTargetSpec(
            schema="b", table="t", columns=(("v", "integer"),)
        )
        res = run(h.write_replace(target, [{"v": 1}], backup=False))
        assert res.backup is None
        assert len(h._client.snapshots) == 0
        assert len(h._client.deletes) == 1

    def test_in_place_snapshot_and_rewrite(self):
        h = Harness(has_data=True)
        target = WriteTargetSpec(
            schema="b", table="t", columns=(("v", "integer"),)
        )
        res = run(h.write_in_place(target, [{"v": 1}]))
        assert res.backup.extra.get("mode") == "snapshot"
        assert len(h._client.snapshots) == 1

    def test_in_place_missing_fails(self):
        h = Harness(has_data=False)
        target = WriteTargetSpec(
            schema="b", table="t", columns=(("v", "integer"),)
        )
        with pytest.raises(ValueError, match="existing target"):
            run(h.write_in_place(target, [{"v": 1}]))

    def test_requires_columns(self):
        h = Harness()
        with pytest.raises(ValueError, match="target.columns"):
            run(h.write_new(WriteTargetSpec(schema="b", table="t"), []))

    def test_connector_inherits_mixin(self):
        from datalic_influxdb import InfluxDBConnector
        assert issubclass(InfluxDBConnector, InfluxDbWriteMixin)
