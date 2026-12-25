"""Tests for SQLite write-back methods (uses real in-memory aiosqlite)."""

from __future__ import annotations

import asyncio

import aiosqlite
import pytest

from datalic_sqlite.writeback import SqliteWriteMixin, WriteTargetSpec


def run(coro):
    return asyncio.run(coro)


class Harness(SqliteWriteMixin):
    def __init__(self, conn):
        self._conn = conn


async def _make():
    conn = await aiosqlite.connect(":memory:")
    return Harness(conn), conn


class TestSqliteWriteBack:
    def test_supports(self):
        async def go():
            h, conn = await _make()
            try:
                assert h.supports_write() == {"new", "replace", "in_place"}
            finally:
                await conn.close()
        run(go())

    def test_new_create_and_insert(self):
        async def go():
            h, conn = await _make()
            try:
                target = WriteTargetSpec(
                    table="orders",
                    columns=(("id", "integer"), ("name", "string")),
                )
                result = await h.write_new(
                    target, [{"id": 1, "name": "Alice"}, {"id": 2, "name": "Bob"}]
                )
                assert result.rows_written == 2
                assert result.mode == "new"
                async with conn.execute("SELECT COUNT(*) FROM orders") as cur:
                    assert (await cur.fetchone())[0] == 2
                # SQL identifier is double-quoted
                assert result.destination == '"orders"'
            finally:
                await conn.close()
        run(go())

    def test_new_existing_fails(self):
        async def go():
            h, conn = await _make()
            try:
                await conn.execute("CREATE TABLE orders (id INTEGER)")
                await conn.commit()
                target = WriteTargetSpec(
                    table="orders", columns=(("id", "integer"),)
                )
                with pytest.raises(ValueError, match="already exists"):
                    await h.write_new(target, [{"id": 1}])
            finally:
                await conn.close()
        run(go())

    def test_replace_renames_to_backup(self):
        async def go():
            h, conn = await _make()
            try:
                await conn.execute("CREATE TABLE orders (id INTEGER)")
                await conn.execute("INSERT INTO orders VALUES (99)")
                await conn.commit()
                target = WriteTargetSpec(
                    table="orders", columns=(("id", "integer"),)
                )
                result = await h.write_replace(target, [{"id": 1}])
                assert result.backup is not None
                assert "bak_" in result.backup.identifier
                # Backup retains original row
                bak_name = result.backup.identifier.strip('"')
                async with conn.execute(
                    f'SELECT id FROM "{bak_name}"'
                ) as cur:
                    assert (await cur.fetchone())[0] == 99
                # Target has new row
                async with conn.execute("SELECT id FROM orders") as cur:
                    assert (await cur.fetchone())[0] == 1
            finally:
                await conn.close()
        run(go())

    def test_replace_without_backup_drops(self):
        async def go():
            h, conn = await _make()
            try:
                await conn.execute("CREATE TABLE orders (id INTEGER)")
                await conn.commit()
                target = WriteTargetSpec(
                    table="orders", columns=(("id", "integer"),)
                )
                result = await h.write_replace(
                    target, [{"id": 1}], backup=False
                )
                assert result.backup is None
                # No backup tables in sqlite_master
                async with conn.execute(
                    "SELECT name FROM sqlite_master WHERE name LIKE '%bak%'"
                ) as cur:
                    assert await cur.fetchone() is None
            finally:
                await conn.close()
        run(go())

    def test_in_place_snapshots_and_replaces(self):
        async def go():
            h, conn = await _make()
            try:
                await conn.execute("CREATE TABLE orders (id INTEGER)")
                await conn.execute("INSERT INTO orders VALUES (99)")
                await conn.commit()
                target = WriteTargetSpec(
                    table="orders", columns=(("id", "integer"),)
                )
                result = await h.write_in_place(target, [{"id": 1}])
                assert result.backup is not None
                assert result.backup.extra.get("mode") == "snapshot"
                # Snapshot preserved
                bak_name = result.backup.identifier.strip('"')
                async with conn.execute(
                    f'SELECT id FROM "{bak_name}"'
                ) as cur:
                    assert (await cur.fetchone())[0] == 99
                # Target holds new row (DELETE+INSERT happened)
                async with conn.execute("SELECT id FROM orders") as cur:
                    rows = await cur.fetchall()
                    assert [r[0] for r in rows] == [1]
            finally:
                await conn.close()
        run(go())

    def test_in_place_missing_table_fails(self):
        async def go():
            h, conn = await _make()
            try:
                target = WriteTargetSpec(
                    table="orders", columns=(("id", "integer"),)
                )
                with pytest.raises(ValueError, match="existing target"):
                    await h.write_in_place(target, [{"id": 1}])
            finally:
                await conn.close()
        run(go())

    def test_requires_columns(self):
        async def go():
            h, conn = await _make()
            try:
                with pytest.raises(ValueError, match="target.columns"):
                    await h.write_new(WriteTargetSpec(table="t"), [])
            finally:
                await conn.close()
        run(go())

    def test_connector_inherits_mixin(self):
        from datalic_sqlite import SQLiteConnector

        assert issubclass(SQLiteConnector, SqliteWriteMixin)

    def test_type_mapping(self):
        async def go():
            h, conn = await _make()
            try:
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
                await h.write_new(target, [])
                async with conn.execute(
                    "SELECT sql FROM sqlite_master WHERE name='t'"
                ) as cur:
                    sql = (await cur.fetchone())[0]
                # SQLite affinities
                assert "TEXT" in sql
                assert "INTEGER" in sql
                assert "REAL" in sql
                assert "BLOB" in sql
            finally:
                await conn.close()
        run(go())
