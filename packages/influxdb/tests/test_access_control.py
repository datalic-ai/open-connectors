"""INFLUX-1 — InfluxDB enforce_read_only tests."""

from __future__ import annotations

import pytest
from datalic_db_core.read_only import ReadOnlyViolationError

from datalic_influxdb import InfluxDBConnector


def _conn():
    return InfluxDBConnector({"url": "http://localhost:8086", "token": "tok", "org": "org"})


class TestFluxWrites:
    @pytest.mark.parametrize("flux", [
        'from(bucket:"data") |> range(start: -1h) |> to(bucket: "out")',
        'from(bucket:"data") |> range(start: -1h) |> experimental.to(bucket: "out")',
        'data |> to(bucket:"out", org:"o")',
    ])
    def test_blocked(self, flux: str) -> None:
        with pytest.raises(ReadOnlyViolationError):
            _conn().enforce_read_only(flux)


class TestInfluxQL:
    @pytest.mark.parametrize("sql", [
        'INSERT INTO "data" SELECT * FROM "raw"',
        'DROP MEASUREMENT "old"',
        'DROP SERIES FROM "data" WHERE time < now()-30d',
        'DROP DATABASE old_db',
        'DROP RETENTION POLICY rp ON db',
        'CREATE DATABASE new_db',
        'CREATE RETENTION POLICY rp ON db DURATION 30d REPLICATION 1',
        'ALTER RETENTION POLICY rp ON db DURATION 7d',
        'DELETE FROM "data" WHERE time < now()-30d',
        'GRANT ALL ON "db" TO "user"',
        'REVOKE READ ON "db" FROM "user"',
    ])
    def test_blocked(self, sql: str) -> None:
        with pytest.raises(ReadOnlyViolationError):
            _conn().enforce_read_only(sql)


class TestAdminAPIs:
    @pytest.mark.parametrize("call", [
        'createBucket(name="b")',
        'deleteBucket(id="b")',
        'updateBucket(id="b")',
        'createTask(name="t")',
        'deleteTask(id="t")',
        'createAuthorization(scope="x")',
        'deleteAuthorization(id="a")',
    ])
    def test_blocked(self, call: str) -> None:
        with pytest.raises(ReadOnlyViolationError):
            _conn().enforce_read_only(call)


class TestAllowedReads:
    @pytest.mark.parametrize("flux", [
        'from(bucket:"data") |> range(start: -1h) |> filter(fn: (r) => r._measurement == "cpu")',
        'from(bucket:"data") |> range(start: -1h) |> mean()',
        'SELECT * FROM "data" WHERE time > now() - 1h',
        'SHOW DATABASES',
        'SHOW MEASUREMENTS',
        'SHOW RETENTION POLICIES',
    ])
    def test_allowed(self, flux: str) -> None:
        _conn().enforce_read_only(flux)
