"""Tests for SQL Server write-back (stubbed aioodbc pool)."""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager

import pytest

from datalic_sqlserver.writeback import SqlServerWriteMixin, WriteTargetSpec


def run(coro):
    return asyncio.run(coro)


class StubCursor:
    def __init__(self, conn):
        self.conn = conn
        self._fetch_next = None

    async def execute(self, sql, params=None):
        self.conn.executed.append(sql)
        if "INFORMATION_SCHEMA.TABLES" in sql:
            self._fetch_next = (1,) if self.conn.existing else None
        if "sp_rename" in sql or "DROP TABLE" in sql:
            self.conn.existing = False
        if "CREATE TABLE" in sql:
            self.conn.existing = True

    async def executemany(self, sql, rows):
        self.conn.executed.append(f"EXECUTEMANY: {sql}")
        self.conn.inserted.extend(rows)

    async def fetchone(self):
        return self._fetch_next

    async def close(self):
        pass


class StubConnection:
    def __init__(self, existing=False):
        self.executed: list[str] = []
        self.inserted: list = []
        self.existing = existing

    async def cursor(self):
        return StubCursor(self)

    async def commit(self):
        self.executed.append("__COMMIT__")


class StubPool:
    def __init__(self, conn):
        self._conn = conn

    @asynccontextmanager
    async def acquire(self):
        yield self._conn


class Harness(SqlServerWriteMixin):
    def __init__(self, existing=False):
        self._conn = StubConnection(existing)
        self._pool = StubPool(self._conn)


class TestSqlServerWriteBack:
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
        # Square-bracket quoting
        assert "[orders]" in create
        assert "BIGINT" in create
        assert "NVARCHAR(MAX)" in create

    def test_new_existing_fails(self):
        h = Harness(existing=True)
        with pytest.raises(ValueError, match="already exists"):
            run(h.write_new(
                WriteTargetSpec(table="orders", columns=(("id", "integer"),)),
                [{"id": 1}],
            ))

    def test_replace_uses_sp_rename(self):
        h = Harness(existing=True)
        res = run(h.write_replace(
            WriteTargetSpec(table="orders", columns=(("id", "integer"),)),
            [{"id": 1}],
        ))
        assert res.backup is not None
        assert "bak_" in res.backup.identifier
        assert any("sp_rename" in s for s in h._conn.executed)

    def test_in_place_select_into_snapshot(self):
        h = Harness(existing=True)
        res = run(h.write_in_place(
            WriteTargetSpec(table="orders", columns=(("id", "integer"),)),
            [{"id": 1}],
        ))
        assert res.backup.extra.get("mode") == "snapshot"
        exec_ = h._conn.executed
        snap = next(i for i, s in enumerate(exec_) if "SELECT * INTO" in s)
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
        from datalic_sqlserver import SQLServerConnector
        assert issubclass(SQLServerConnector, SqlServerWriteMixin)
