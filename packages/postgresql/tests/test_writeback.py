"""Tests for PostgreSQL write-back methods.

Uses a stub asyncpg pool to verify SQL emission + transaction boundaries
without requiring a real Postgres instance. Integration tests with a
real DB live in the postgresql connector's integration suite.
"""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager

import pytest

from datalic_postgresql.writeback import (
    PostgresWriteMixin,
    WriteTargetSpec,
)


def run(coro):
    return asyncio.run(coro)


# ─── Stub asyncpg pool/connection ────────────────────────────────────────────


class StubConnection:
    def __init__(self, existing_tables: set[str] | None = None):
        self.executed: list[str] = []
        self.copied: list[tuple[str, list, list[str]]] = []
        self.existing_tables = existing_tables or set()
        self._in_txn = False

    async def execute(self, sql: str, *args):
        self.executed.append(sql)
        # Pattern-track rename/drop/create so fetchval sees the right state
        import re
        if re.match(r"^ALTER TABLE.*RENAME TO", sql, re.IGNORECASE):
            # pretend to rename — not tracked, just mark action
            pass
        if re.match(r"^DROP TABLE", sql, re.IGNORECASE):
            pass
        if re.match(r"^CREATE TABLE", sql, re.IGNORECASE):
            m = re.search(r'CREATE TABLE\s+"?([^"\s]+)"?\.?"?([^"\s(]+)?"?', sql)
            # just no-op
        return None

    async def fetchval(self, sql: str, *args):
        # information_schema.tables lookup: args = (schema, table)
        if "information_schema.tables" in sql and len(args) == 2:
            schema, table = args
            return 1 if f"{schema}.{table}" in self.existing_tables else None
        return None

    async def copy_records_to_table(
        self, table_name, *, records, columns, schema_name="public"
    ):
        self.copied.append((f"{schema_name}.{table_name}", records, columns))
        return None

    @asynccontextmanager
    async def transaction(self):
        self._in_txn = True
        self.executed.append("__BEGIN__")
        try:
            yield
            self.executed.append("__COMMIT__")
        except Exception:
            self.executed.append("__ROLLBACK__")
            raise
        finally:
            self._in_txn = False


class StubPool:
    def __init__(self, conn: StubConnection):
        self._conn = conn

    @asynccontextmanager
    async def acquire(self):
        yield self._conn


class StubConnector(PostgresWriteMixin):
    def __init__(self, existing_tables=None):
        self._conn = StubConnection(existing_tables)
        self._pool = StubPool(self._conn)


# ─── Supports contract ───────────────────────────────────────────────────────


class TestSupports:
    def test_supports_all_three_modes(self):
        c = StubConnector()
        assert c.supports_write() == {"new", "replace", "in_place"}


# ─── write_new ──────────────────────────────────────────────────────────────


class TestWriteNew:
    def test_create_and_copy(self):
        c = StubConnector()
        target = WriteTargetSpec(
            schema="public",
            table="orders",
            columns=(("id", "integer"), ("name", "string")),
        )
        rows = [{"id": 1, "name": "Alice"}, {"id": 2, "name": "Bob"}]

        result = run(c.write_new(target, rows))

        assert result.rows_written == 2
        assert result.mode == "new"
        assert "public.orders" in result.destination or "orders" in result.destination
        assert any("CREATE TABLE" in s for s in c._conn.executed)
        assert len(c._conn.copied) == 1
        copied_table, copied_rows, copied_cols = c._conn.copied[0]
        assert copied_cols == ["id", "name"]
        assert len(copied_rows) == 2

    def test_existing_table_fails(self):
        c = StubConnector(existing_tables={"public.orders"})
        target = WriteTargetSpec(
            schema="public",
            table="orders",
            columns=(("id", "integer"),),
        )
        with pytest.raises(ValueError, match="already exists"):
            run(c.write_new(target, [{"id": 1}]))

    def test_requires_columns(self):
        c = StubConnector()
        target = WriteTargetSpec(table="orders")
        with pytest.raises(ValueError, match="target.columns"):
            run(c.write_new(target, []))

    def test_type_mapping(self):
        c = StubConnector()
        target = WriteTargetSpec(
            table="t",
            columns=(
                ("s", "string"),
                ("i", "integer"),
                ("f", "float"),
                ("b", "boolean"),
                ("d", "date"),
                ("ts", "timestamp"),
                ("j", "json"),
            ),
        )
        run(c.write_new(target, []))
        create_sql = next(s for s in c._conn.executed if "CREATE TABLE" in s)
        assert "TEXT" in create_sql
        assert "BIGINT" in create_sql
        assert "DOUBLE PRECISION" in create_sql
        assert "BOOLEAN" in create_sql
        assert "DATE" in create_sql
        assert "TIMESTAMP" in create_sql
        assert "JSONB" in create_sql


# ─── write_replace ──────────────────────────────────────────────────────────


class TestWriteReplace:
    def test_renames_to_backup(self):
        c = StubConnector(existing_tables={"public.orders"})
        target = WriteTargetSpec(
            schema="public",
            table="orders",
            columns=(("id", "integer"),),
        )
        result = run(c.write_replace(target, [{"id": 1}]))

        assert result.backup is not None
        assert "bak_" in result.backup.identifier
        # Sequence: BEGIN, RENAME, CREATE, COMMIT
        rename_idx = next(
            i for i, s in enumerate(c._conn.executed)
            if "RENAME TO" in s
        )
        create_idx = next(
            i for i, s in enumerate(c._conn.executed)
            if "CREATE TABLE" in s
        )
        assert rename_idx < create_idx

    def test_without_backup_drops_existing(self):
        c = StubConnector(existing_tables={"public.orders"})
        target = WriteTargetSpec(
            schema="public",
            table="orders",
            columns=(("id", "integer"),),
        )
        result = run(c.write_replace(target, [], backup=False))

        assert result.backup is None
        assert any("DROP TABLE" in s for s in c._conn.executed)

    def test_no_backup_when_table_absent(self):
        c = StubConnector()  # no existing table
        target = WriteTargetSpec(
            schema="public",
            table="orders",
            columns=(("id", "integer"),),
        )
        result = run(c.write_replace(target, [{"id": 1}]))

        assert result.backup is None
        assert not any("RENAME TO" in s for s in c._conn.executed)
        assert any("CREATE TABLE" in s for s in c._conn.executed)

    def test_transaction_wraps_the_operation(self):
        c = StubConnector(existing_tables={"public.orders"})
        target = WriteTargetSpec(
            schema="public",
            table="orders",
            columns=(("id", "integer"),),
        )
        run(c.write_replace(target, [{"id": 1}]))
        assert "__BEGIN__" in c._conn.executed
        assert "__COMMIT__" in c._conn.executed


# ─── write_in_place ─────────────────────────────────────────────────────────


class TestWriteInPlace:
    def test_snapshots_then_truncates(self):
        c = StubConnector(existing_tables={"public.orders"})
        target = WriteTargetSpec(
            schema="public",
            table="orders",
            columns=(("id", "integer"),),
        )
        result = run(c.write_in_place(target, [{"id": 1}]))

        assert result.backup is not None
        assert result.backup.extra and result.backup.extra.get("mode") == "snapshot"
        # Sequence: snapshot CREATE, BEGIN, TRUNCATE, COMMIT
        snapshot_idx = next(
            i for i, s in enumerate(c._conn.executed)
            if "CREATE TABLE" in s and "AS" in s
        )
        truncate_idx = next(
            i for i, s in enumerate(c._conn.executed)
            if "TRUNCATE" in s
        )
        assert snapshot_idx < truncate_idx

    def test_missing_table_fails(self):
        c = StubConnector()
        target = WriteTargetSpec(
            schema="public",
            table="orders",
            columns=(("id", "integer"),),
        )
        with pytest.raises(ValueError, match="existing target"):
            run(c.write_in_place(target, [{"id": 1}]))


# ─── Identifier quoting + type mapping helpers ──────────────────────────────


class TestHelpers:
    def test_identifier_quoting(self):
        from datalic_postgresql.writeback import _q, _qualified

        assert _q("orders") == '"orders"'
        assert _q('weird"name') == '"weird""name"'

        t = WriteTargetSpec(schema="public", table="orders")
        assert _qualified(t) == '"public"."orders"'

        t = WriteTargetSpec(table="orders")
        assert _qualified(t) == '"orders"'

    def test_connector_inherits_mixin(self):
        """Smoke test: the real PostgreSQLConnector has the mixin."""
        from datalic_postgresql import PostgreSQLConnector

        assert issubclass(PostgreSQLConnector, PostgresWriteMixin)
