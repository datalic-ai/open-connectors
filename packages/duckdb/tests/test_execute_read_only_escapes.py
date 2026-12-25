"""A read-only DuckDB connection refuses reads that escape the database.

Symptom that motivated this: on a connection opened ``read_only``, DuckDB
itself refuses writes to the file, but ``SELECT * FROM query('...')``,
``SELECT getenv('AWS_SECRET_ACCESS_KEY')`` and ``SELECT * FROM
read_text('/etc/passwd')`` are reads to DuckDB — they ran through
``execute()`` unchallenged.
"""

from __future__ import annotations

import duckdb
import pytest
from datalic_db_core.read_only import ReadOnlyViolationError

from datalic_duckdb import DuckDBConnector


@pytest.fixture
def db_path(tmp_path):
    path = tmp_path / "ro.duckdb"
    conn = duckdb.connect(str(path))
    conn.execute("CREATE TABLE t AS SELECT 1 AS a")
    conn.close()
    return path


@pytest.mark.parametrize("sql", [
    "SELECT * FROM query('SELECT 42')",
    "SELECT getenv('HOME')",
    "SELECT * FROM read_text('/etc/passwd')",
    "SELECT * FROM '/etc/passwd'",
    "INSERT INTO t VALUES (2)",
])
async def test_execute_refuses_escapes_on_a_read_only_connection(db_path, sql):
    conn = DuckDBConnector({"path": str(db_path), "read_only": True})
    try:
        with pytest.raises(ReadOnlyViolationError):
            await conn.execute(sql)
    finally:
        await conn.disconnect()


async def test_execute_reads_a_file_inside_the_configured_roots(db_path, tmp_path):
    data = tmp_path / "data"
    data.mkdir()
    (data / "x.csv").write_text("a\n7\n")
    conn = DuckDBConnector({"path": str(db_path), "read_only": True, "file_roots": [str(data)]})
    try:
        res = await conn.execute(f"SELECT a FROM read_csv('{data}/x.csv')")
        assert res.rows and list(res.rows[0].values())[0] == 7
        res = await conn.execute("SELECT a FROM t")
        assert res.row_count == 1
    finally:
        await conn.disconnect()


def test_a_bad_root_fails_at_configuration_time():
    with pytest.raises(ValueError):
        DuckDBConnector({"read_only": True, "file_roots": ["/"]})
