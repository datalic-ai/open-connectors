"""Tests for Databricks write-back (stubbed sync connection)."""

from __future__ import annotations

import asyncio

import pytest

from datalic_databricks.writeback import DatabricksWriteMixin, WriteTargetSpec


def run(coro):
    return asyncio.run(coro)


class StubCursor:
    def __init__(self, conn):
        self.conn = conn
        self._fetch_next = None

    def execute(self, sql, params=None):
        self.conn.executed.append(sql)
        if "information_schema.tables" in sql:
            self._fetch_next = (1,) if self.conn.existing else None
        if "RENAME TO" in sql or "DROP TABLE" in sql:
            self.conn.existing = False
        if "CREATE TABLE" in sql and "AS SELECT" not in sql:
            self.conn.existing = True

    def executemany(self, sql, rows):
        self.conn.executed.append(f"EXECUTEMANY: {sql}")
        self.conn.inserted.extend(rows)

    def fetchone(self):
        return self._fetch_next

    def close(self):
        pass


class StubConnection:
    def __init__(self, existing=False):
        self.executed: list[str] = []
        self.inserted: list = []
        self.existing = existing

    def cursor(self):
        return StubCursor(self)


class Harness(DatabricksWriteMixin):
    def __init__(self, existing=False):
        self._conn = StubConnection(existing)


class TestDatabricksWriteBack:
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
        create = next(s for s in h._conn.executed if "CREATE TABLE" in s)
        assert "BIGINT" in create
        assert "STRING" in create
        assert "VARIANT" not in create  # didn't request json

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
        assert any("RENAME TO" in s for s in h._conn.executed)

    def test_in_place_snapshots_and_truncates(self):
        h = Harness(existing=True)
        res = run(h.write_in_place(
            WriteTargetSpec(table="orders", columns=(("id", "integer"),)),
            [{"id": 1}],
        ))
        assert res.backup.extra.get("mode") == "snapshot"
        exec_ = h._conn.executed
        snap = next(i for i, s in enumerate(exec_) if "AS SELECT" in s)
        trunc = next(i for i, s in enumerate(exec_) if "TRUNCATE" in s)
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
        from datalic_databricks import DatabricksConnector
        assert issubclass(DatabricksConnector, DatabricksWriteMixin)
