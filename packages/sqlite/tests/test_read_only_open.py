"""A read-only SQLite connection leaves the database file alone.

Symptom that motivated these tests: ``connect()`` always ran
``PRAGMA journal_mode=WAL``, a persistent write to the database file that
also created ``<db>-wal`` / ``<db>-shm`` files next to a database the user
had opened read-only. A read-only connection now opens through SQLite's
``mode=ro`` URI and never changes the journal mode.
"""

from __future__ import annotations

import asyncio
import shutil
import sqlite3
import tempfile
from pathlib import Path

import pytest

from datalic_sqlite import SQLiteConnector


def _run(coro):
    return asyncio.new_event_loop().run_until_complete(coro)


@pytest.fixture
def tmp_dir():
    # The connector only opens files under the home directory or /tmp, and
    # pytest's tmp_path lives elsewhere on macOS.
    d = Path(tempfile.mkdtemp(dir="/tmp"))
    yield d
    shutil.rmtree(d, ignore_errors=True)


@pytest.fixture
def db_file(tmp_dir: Path) -> Path:
    path = tmp_dir / "data base.db"  # a space proves the URI is encoded
    con = sqlite3.connect(path)
    con.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)")
    con.executemany("INSERT INTO t (v) VALUES (?)", [("a",), ("b",)])
    con.commit()
    con.close()
    return path


def _journal_mode(path: Path) -> str:
    con = sqlite3.connect(path)
    try:
        return con.execute("PRAGMA journal_mode").fetchone()[0]
    finally:
        con.close()


def _siblings(path: Path) -> set[str]:
    return {p.name for p in path.parent.iterdir()} - {path.name}


def test_read_only_connection_creates_no_wal_or_shm_files(db_file: Path):
    async def go():
        c = SQLiteConnector({"path": str(db_file), "read_only": True})
        await c.connect()
        resp = await c.execute("SELECT v FROM t ORDER BY id")
        await c.disconnect()
        return resp

    resp = _run(go())
    assert [r["v"] for r in resp.rows] == ["a", "b"]
    assert _siblings(db_file) == set()
    assert _journal_mode(db_file) == "delete"


def test_read_only_is_the_default(db_file: Path):
    async def go():
        c = SQLiteConnector({"path": str(db_file)})
        await c.connect()
        await c.execute("SELECT count(*) AS n FROM t")
        await c.disconnect()

    _run(go())
    assert _siblings(db_file) == set()


def test_read_only_connection_refuses_writes_at_the_engine(db_file: Path):
    """Below the parser guard: the file handle itself is read-only."""
    async def go():
        c = SQLiteConnector({"path": str(db_file), "read_only": True})
        await c.connect()
        try:
            await c._conn.execute("INSERT INTO t (v) VALUES ('x')")
        finally:
            await c.disconnect()

    with pytest.raises(sqlite3.OperationalError, match="readonly"):
        _run(go())


def test_read_only_open_of_a_missing_file_does_not_create_it(tmp_dir: Path):
    missing = tmp_dir / "nope.db"

    async def go():
        c = SQLiteConnector({"path": str(missing), "read_only": True})
        await c.connect()

    with pytest.raises(sqlite3.OperationalError):
        _run(go())
    assert not missing.exists()


def test_asking_for_a_writable_file_does_not_make_one(db_file: Path):
    async def go():
        c = SQLiteConnector({"path": str(db_file), "read_only": False})
        await c.connect()
        await c.disconnect()

    before = _journal_mode(db_file)
    _run(go())
    assert _journal_mode(db_file) == before != "wal"
