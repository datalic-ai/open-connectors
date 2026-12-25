"""Tests for Redshift write-back (stubbed asyncpg pool)."""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager

import pytest

from datalic_redshift.writeback import RedshiftWriteMixin, WriteTargetSpec


def run(coro):
    return asyncio.run(coro)


class StubConnection:
    def __init__(self, existing=False):
        self.executed: list[str] = []
        self.executemany_rows: list = []
        self.existing = existing

    async def fetchval(self, sql, *params):
        return 1 if self.existing else None

    async def execute(self, sql):
        self.executed.append(sql)
        if "RENAME TO" in sql or "DROP TABLE" in sql:
            self.existing = False
        if "CREATE TABLE" in sql and "AS SELECT" not in sql:
            self.existing = True

    async def executemany(self, sql, rows):
        self.executed.append(f"EXECUTEMANY: {sql}")
        self.executemany_rows.extend(rows)

    @asynccontextmanager
    async def transaction(self):
        self.executed.append("__BEGIN__")
        yield
        self.executed.append("__COMMIT__")


class StubPool:
    def __init__(self, conn):
        self._conn = conn

    @asynccontextmanager
    async def acquire(self):
        yield self._conn


class Harness(RedshiftWriteMixin):
    def __init__(self, existing=False):
        self._conn = StubConnection(existing)
        self._pool = StubPool(self._conn)


class TestRedshiftWriteBack:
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
        assert any("CREATE TABLE" in s for s in h._conn.executed)
        create = next(s for s in h._conn.executed if "CREATE TABLE" in s)
        assert "BIGINT" in create
        assert "VARCHAR(MAX)" in create
        assert any("EXECUTEMANY" in s for s in h._conn.executed)

    def test_new_existing_fails(self):
        h = Harness(existing=True)
        with pytest.raises(ValueError, match="already exists"):
            run(h.write_new(
                WriteTargetSpec(table="orders", columns=(("id", "integer"),)),
                [{"id": 1}],
            ))

    def test_replace_renames_to_backup(self):
        h = Harness(existing=True)
        res = run(h.write_replace(
            WriteTargetSpec(table="orders", columns=(("id", "integer"),)),
            [{"id": 1}],
        ))
        assert res.backup is not None
        assert "bak_" in res.backup.identifier
        assert any("RENAME TO" in s for s in h._conn.executed)

    def test_in_place_snapshots_and_truncates(self):
        h = Harness(existing=True)
        res = run(h.write_in_place(
            WriteTargetSpec(table="orders", columns=(("id", "integer"),)),
            [{"id": 1}],
        ))
        assert res.backup.extra.get("mode") == "snapshot"
        exec_ = h._conn.executed
        snap_idx = next(i for i, s in enumerate(exec_) if "AS SELECT" in s)
        trunc_idx = next(i for i, s in enumerate(exec_) if "TRUNCATE" in s)
        assert snap_idx < trunc_idx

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
        from datalic_redshift import RedshiftConnector
        assert issubclass(RedshiftConnector, RedshiftWriteMixin)
