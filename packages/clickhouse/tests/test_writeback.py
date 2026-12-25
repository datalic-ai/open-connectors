"""Tests for ClickHouse write-back (stubbed clickhouse-driver Client)."""

from __future__ import annotations

import asyncio

import pytest

from datalic_clickhouse.writeback import ClickHouseWriteMixin, WriteTargetSpec


def run(coro):
    return asyncio.run(coro)


class StubClient:
    def __init__(self, existing=False):
        self.executed: list[tuple] = []
        self.inserted: list = []
        self.existing = existing

    def execute(self, sql, params=None):
        self.executed.append((sql, params))
        if "system.tables" in sql:
            return [(1 if self.existing else 0,)]
        if "RENAME TABLE" in sql or "DROP TABLE" in sql:
            self.existing = False
        if sql.startswith("CREATE TABLE") and "AS " not in sql:
            self.existing = True
        if sql.startswith("INSERT INTO") and isinstance(params, list):
            self.inserted.extend(params)
        return []


class Harness(ClickHouseWriteMixin):
    def __init__(self, existing=False):
        self._client = StubClient(existing)

    async def _run(self, fn, *args, **kwargs):
        return fn(*args, **kwargs)


class TestClickHouseWriteBack:
    def test_supports(self):
        assert Harness().supports_write() == {"new", "replace", "in_place"}

    def test_new_create_and_insert(self):
        h = Harness()
        target = WriteTargetSpec(
            table="orders",
            columns=(("id", "integer"), ("name", "string")),
        )
        res = run(h.write_new(target, [{"id": 1, "name": "A"}]))
        assert res.rows_written == 1
        create_sql = next(sql for sql, _ in h._client.executed if sql.startswith("CREATE TABLE"))
        assert "Int64" in create_sql
        assert "String" in create_sql
        assert "ENGINE = MergeTree" in create_sql
        assert h._client.inserted == [(1, "A")]

    def test_new_existing_fails(self):
        h = Harness(existing=True)
        with pytest.raises(ValueError, match="already exists"):
            run(h.write_new(
                WriteTargetSpec(table="orders", columns=(("id", "integer"),)),
                [{"id": 1}],
            ))

    def test_replace_rename(self):
        h = Harness(existing=True)
        res = run(h.write_replace(
            WriteTargetSpec(table="orders", columns=(("id", "integer"),)),
            [{"id": 1}],
        ))
        assert res.backup is not None
        assert any("RENAME TABLE" in sql for sql, _ in h._client.executed)

    def test_in_place_snapshots_and_truncates(self):
        h = Harness(existing=True)
        res = run(h.write_in_place(
            WriteTargetSpec(table="orders", columns=(("id", "integer"),)),
            [{"id": 1}],
        ))
        assert res.backup.extra.get("mode") == "snapshot"
        sqls = [sql for sql, _ in h._client.executed]
        snap = next(i for i, s in enumerate(sqls) if "INSERT INTO" in s and "SELECT * FROM" in s)
        trunc = next(i for i, s in enumerate(sqls) if "TRUNCATE" in s)
        assert snap < trunc

    def test_in_place_missing_fails(self):
        h = Harness(existing=False)
        with pytest.raises(ValueError, match="existing target"):
            run(h.write_in_place(
                WriteTargetSpec(table="orders", columns=(("id", "integer"),)),
                [{"id": 1}],
            ))

    def test_requires_columns(self):
        with pytest.raises(ValueError, match="target.columns"):
            run(Harness().write_new(WriteTargetSpec(table="t"), []))

    def test_connector_inherits_mixin(self):
        from datalic_clickhouse import ClickHouseConnector
        assert issubclass(ClickHouseConnector, ClickHouseWriteMixin)
