"""DuckDBWriteMixin tests — write_new / write_replace / write_in_place."""

import asyncio

import duckdb
import pytest

from datalic_duckdb import DuckDBConnector
from datalic_duckdb.writeback import WriteTargetSpec


def _run(coro):
    return asyncio.new_event_loop().run_until_complete(coro)


def _connector(path: str, schema: str = "user_data") -> DuckDBConnector:
    c = DuckDBConnector({"path": path, "schema": schema})
    _run(c.connect())
    return c


def _target(table: str, schema: str = "user_data") -> WriteTargetSpec:
    return WriteTargetSpec(
        schema=schema,
        table=table,
        columns=(("id", "integer"), ("name", "string"), ("score", "float")),
    )


def _rows():
    return [
        {"id": 1, "name": "Alice", "score": 90.5},
        {"id": 2, "name": "Bob",   "score": 72.0},
        {"id": 3, "name": "Carol", "score": 88.25},
    ]


def test_supports_write_reports_three_modes():
    c = DuckDBConnector({"path": ":memory:", "schema": "main"})
    assert c.supports_write() == {"new", "replace", "in_place"}


def test_write_new_creates_and_populates(tmp_path):
    path = str(tmp_path / "t.duckdb")
    duckdb.connect(path).execute('CREATE SCHEMA IF NOT EXISTS "user_data"').close()
    c = _connector(path)

    result = _run(c.write_new(_target("cleaned"), _rows()))
    assert result.mode == "new"
    assert result.rows_written == 3

    verify = duckdb.connect(path)
    try:
        rows = verify.execute(
            'SELECT "id", "name", "score" FROM "user_data"."cleaned" ORDER BY "id"'
        ).fetchall()
    finally:
        verify.close()
    assert rows == [(1, "Alice", 90.5), (2, "Bob", 72.0), (3, "Carol", 88.25)]
    _run(c.disconnect())


def test_write_new_rejects_when_target_exists(tmp_path):
    path = str(tmp_path / "t.duckdb")
    db = duckdb.connect(path)
    db.execute('CREATE SCHEMA "user_data"')
    db.execute('CREATE TABLE "user_data"."cleaned" (id INTEGER)')
    db.close()

    c = _connector(path)
    with pytest.raises(ValueError, match="already exists"):
        _run(c.write_new(_target("cleaned"), _rows()))
    _run(c.disconnect())


def test_write_replace_backs_up_and_swaps(tmp_path):
    path = str(tmp_path / "t.duckdb")
    db = duckdb.connect(path)
    db.execute('CREATE SCHEMA "user_data"')
    db.execute('CREATE TABLE "user_data"."cleaned" (id INTEGER, name VARCHAR)')
    db.execute("INSERT INTO \"user_data\".\"cleaned\" VALUES (99, 'old')")
    db.close()

    c = _connector(path)
    result = _run(c.write_replace(_target("cleaned"), _rows(), backup=True))
    assert result.mode == "replace"
    assert result.backup is not None
    assert "bak_" in result.backup.identifier

    verify = duckdb.connect(path)
    try:
        live = verify.execute(
            'SELECT COUNT(*) FROM "user_data"."cleaned"'
        ).fetchone()[0]
        assert live == 3
        # Backup preserves the original row.
        bak_rows = verify.execute(
            f'SELECT "id" FROM {result.backup.identifier}'
        ).fetchall()
        assert bak_rows == [(99,)]
    finally:
        verify.close()
    _run(c.disconnect())


def test_write_in_place_preserves_schema_and_backs_up(tmp_path):
    path = str(tmp_path / "t.duckdb")
    db = duckdb.connect(path)
    db.execute('CREATE SCHEMA "user_data"')
    db.execute(
        'CREATE TABLE "user_data"."cleaned" (id INTEGER, name VARCHAR, score DOUBLE)'
    )
    db.execute("INSERT INTO \"user_data\".\"cleaned\" VALUES (99, 'old', 0.0)")
    db.close()

    c = _connector(path)
    result = _run(c.write_in_place(_target("cleaned"), _rows(), backup=True))
    assert result.mode == "in_place"
    assert result.backup is not None

    verify = duckdb.connect(path)
    try:
        rows = verify.execute(
            'SELECT "id" FROM "user_data"."cleaned" ORDER BY "id"'
        ).fetchall()
        assert rows == [(1,), (2,), (3,)]
        # Original row preserved in the backup.
        bak_rows = verify.execute(
            f'SELECT "id" FROM {result.backup.identifier}'
        ).fetchall()
        assert bak_rows == [(99,)]
    finally:
        verify.close()
    _run(c.disconnect())


def test_write_in_place_requires_existing_target(tmp_path):
    path = str(tmp_path / "t.duckdb")
    duckdb.connect(path).execute('CREATE SCHEMA "user_data"').close()
    c = _connector(path)
    with pytest.raises(ValueError, match="not found"):
        _run(c.write_in_place(_target("missing"), _rows()))
    _run(c.disconnect())
