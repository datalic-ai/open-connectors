"""Tests for MySQL write-back methods (stubbed aiomysql)."""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager

import pytest

from datalic_mysql.writeback import MysqlWriteMixin, WriteTargetSpec


def run(coro):
    return asyncio.run(coro)


# ─── Stub aiomysql pool / connection / cursor ───────────────────────────────


class StubCursor:
    def __init__(self, conn: "StubConnection"):
        self.conn = conn

    async def execute(self, sql, params=None):
        self.conn.executed.append(sql)
        self.conn._last_params = params

    async def executemany(self, sql, rows):
        self.conn.executed.append(f"EXECUTEMANY: {sql}")
        self.conn.rows_inserted.extend(rows)

    async def fetchone(self):
        # information_schema.tables lookup
        params = self.conn._last_params or ()
        if len(params) == 2 and params[1] in self.conn.existing_tables:
            return (1,)
        return None

    async def __aenter__(self):
        return self

    async def __aexit__(self, *a):
        pass


class StubConnection:
    def __init__(self, existing_tables=None):
        self.executed: list[str] = []
        self.rows_inserted: list = []
        self.existing_tables = existing_tables or set()
        self._last_params = None

    def cursor(self):
        return StubCursor(self)

    async def commit(self):
        self.executed.append("__COMMIT__")


class StubPool:
    def __init__(self, conn):
        self._conn = conn

    @asynccontextmanager
    async def acquire(self):
        yield self._conn


class StubConnector(MysqlWriteMixin):
    def __init__(self, existing_tables=None):
        self._conn = StubConnection(existing_tables)
        self._pool = StubPool(self._conn)


# ─── Tests ──────────────────────────────────────────────────────────────────


class TestMysqlWriteBack:
    def test_supports(self):
        c = StubConnector()
        assert c.supports_write() == {"new", "replace", "in_place"}

    def test_new_create_and_insert(self):
        c = StubConnector()
        target = WriteTargetSpec(
            table="orders",
            columns=(("id", "integer"), ("name", "string")),
        )
        result = run(
            c.write_new(target, [{"id": 1, "name": "Alice"}, {"id": 2, "name": "Bob"}])
        )
        assert result.rows_written == 2
        assert any("CREATE TABLE" in s for s in c._conn.executed)
        # MySQL uses backtick quoting
        create_sql = next(s for s in c._conn.executed if "CREATE TABLE" in s)
        assert "`orders`" in create_sql
        # Type mapping
        assert "BIGINT" in create_sql
        assert "TEXT" in create_sql
        # executemany was called
        assert any("EXECUTEMANY" in s for s in c._conn.executed)
        assert len(c._conn.rows_inserted) == 2

    def test_new_existing_fails(self):
        c = StubConnector(existing_tables={"orders"})
        target = WriteTargetSpec(
            table="orders", columns=(("id", "integer"),)
        )
        with pytest.raises(ValueError, match="already exists"):
            run(c.write_new(target, [{"id": 1}]))

    def test_replace_renames_to_backup(self):
        c = StubConnector(existing_tables={"orders"})
        target = WriteTargetSpec(
            table="orders", columns=(("id", "integer"),)
        )
        result = run(c.write_replace(target, [{"id": 1}]))
        assert result.backup is not None
        assert "bak_" in result.backup.identifier
        assert any("RENAME TABLE" in s for s in c._conn.executed)

    def test_replace_without_backup_drops(self):
        c = StubConnector(existing_tables={"orders"})
        target = WriteTargetSpec(
            table="orders", columns=(("id", "integer"),)
        )
        result = run(c.write_replace(target, [{"id": 1}], backup=False))
        assert result.backup is None
        assert any("DROP TABLE" in s for s in c._conn.executed)

    def test_in_place_snapshots_and_truncates(self):
        c = StubConnector(existing_tables={"orders"})
        target = WriteTargetSpec(
            table="orders", columns=(("id", "integer"),)
        )
        result = run(c.write_in_place(target, [{"id": 1}]))
        assert result.backup is not None
        assert result.backup.extra.get("mode") == "snapshot"
        # Sequence check
        exec_ = c._conn.executed
        snap_idx = next(i for i, s in enumerate(exec_) if "AS SELECT" in s)
        trunc_idx = next(i for i, s in enumerate(exec_) if "TRUNCATE" in s)
        assert snap_idx < trunc_idx

    def test_in_place_missing_table_fails(self):
        c = StubConnector()
        target = WriteTargetSpec(
            table="orders", columns=(("id", "integer"),)
        )
        with pytest.raises(ValueError, match="existing target"):
            run(c.write_in_place(target, [{"id": 1}]))

    def test_requires_columns(self):
        c = StubConnector()
        with pytest.raises(ValueError, match="target.columns"):
            run(c.write_new(WriteTargetSpec(table="t"), []))

    def test_connector_inherits_mixin(self):
        from datalic_mysql import MySQLConnector

        assert issubclass(MySQLConnector, MysqlWriteMixin)

    def test_type_mapping(self):
        c = StubConnector()
        target = WriteTargetSpec(
            table="t",
            columns=(
                ("s", "string"),
                ("i", "integer"),
                ("f", "float"),
                ("b", "boolean"),
                ("ts", "timestamp"),
                ("j", "json"),
                ("bin", "binary"),
            ),
        )
        run(c.write_new(target, []))
        create = next(s for s in c._conn.executed if "CREATE TABLE" in s)
        assert "TEXT" in create and "BIGINT" in create
        assert "DOUBLE" in create and "BOOLEAN" in create
        assert "DATETIME" in create and "JSON" in create and "BLOB" in create
