"""DuckDB read-only guard: shared bypass corpus plus DuckDB-specific cases.

Symptom that motivated this: the keyword guard let structurally-hidden
writes through (data-modifying CTEs, ``SELECT ... INTO``, ``EXPLAIN
ANALYZE <write>``, ``CALL`` / procedure blocks, a second statement after
``;``) and every side-effecting function call that is spelled as a
``SELECT``. Each attack below must be refused; each read must still run.
"""

from __future__ import annotations

import logging

import pytest
from datalic_db_core.read_only import ReadOnlyViolationError
from datalic_db_core.read_guard import ReadOnlyQueryError
from datalic_db_core.read_guard_corpus import BYPASS_ATTEMPTS, LEGITIMATE_READS

from datalic_duckdb.read_guard import enforce_duckdb_read_only, raise_if_not_read_only

DIALECT_BYPASSES = [
    "COPY t TO '/tmp/x.parquet' (FORMAT PARQUET)",
    "COPY (SELECT 1) TO '/tmp/x.csv'",
    'INSTALL httpfs',
    'LOAD httpfs',
    "ATTACH 'postgres:dbname=x' AS pg",
    'PRAGMA enable_external_access',
    'SET enable_external_access = true',
    'CREATE OR REPLACE TABLE x AS SELECT 1',
    "EXPORT DATABASE '/tmp/x'",
    "SELECT nextval('seq')",
    'EXPLAIN ANALYZE SELECT * FROM t',
]

# Reads that escape the database on a read-only connection with no
# ``file_roots``: SQL from a string, the host's environment and credentials,
# arbitrary files and URLs, foreign databases. Symptom that motivated these:
# ``SELECT * FROM query('DROP TABLE t')`` / ``getenv('AWS_SECRET_ACCESS_KEY')``
# / ``read_text('/etc/passwd')`` all parsed as plain SELECTs and passed.
ESCAPE_BYPASSES = [
    "SELECT * FROM query('CREATE TABLE x AS SELECT 1')",
    "SELECT * FROM query_table('t')",
    "SELECT getenv('AWS_SECRET_ACCESS_KEY')",
    "SELECT * FROM t WHERE a = getenv('HOME')",
    "WITH s AS (SELECT getenv('HOME') AS h) SELECT * FROM s",
    "SELECT * FROM duckdb_secrets()",
    "SELECT * FROM load_aws_credentials()",
    "SELECT * FROM read_csv_auto('data.csv')",
    "SELECT * FROM read_parquet('/etc/passwd')",
    "SELECT * FROM read_text('/etc/passwd')",
    "SELECT * FROM read_blob('~/.ssh/id_rsa')",
    "SELECT * FROM glob('/**')",
    "SELECT * FROM '/etc/passwd'",
    "SELECT * FROM 'https://example.com/x.csv'",
    "SELECT * FROM 's3://bucket/key.parquet'",
    "SELECT * FROM t WHERE a IN (SELECT a FROM read_csv('/tmp/x.csv'))",
    "SELECT * FROM iceberg_scan('s3://bucket/table')",
    "SELECT * FROM delta_scan('/data/delta')",
    "SELECT * FROM postgres_scan('host=x', 'public', 't')",
    "SELECT * FROM sqlite_scan('/tmp/x.db', 't')",
    "SELECT * FROM json_execute_serialized_sql('...')",
    "SUMMARIZE '/etc/passwd'",
    "EXPLAIN SELECT * FROM read_csv('/etc/passwd')",
]

DIALECT_READS = [
    'SELECT a, list_agg(b) FROM t GROUP BY ALL',
    'SELECT * FROM t QUALIFY row_number() OVER (PARTITION BY a ORDER BY b) = 1',
    'SELECT * EXCLUDE (secret) FROM t',
    'DESCRIBE t',
    'SUMMARIZE t',
    'EXPLAIN SELECT * FROM t',
]

# Portable reads whose ANSI spelling this dialect does not accept.
_NOT_THIS_DIALECT: set[str] = set()


@pytest.fixture(autouse=True)
def _quiet(caplog):
    caplog.set_level(logging.ERROR)


@pytest.mark.parametrize("sql", [*BYPASS_ATTEMPTS, *DIALECT_BYPASSES])
def test_bypass_is_refused(sql):
    with pytest.raises(ReadOnlyQueryError):
        enforce_duckdb_read_only(sql)


@pytest.mark.parametrize("sql", DIALECT_BYPASSES)
def test_bypass_is_refused_with_the_canonical_read_only_error(sql):
    with pytest.raises(ReadOnlyViolationError):
        raise_if_not_read_only(sql)


@pytest.mark.parametrize("sql", [*LEGITIMATE_READS, *DIALECT_READS])
def test_legitimate_read_is_accepted(sql):
    if sql in _NOT_THIS_DIALECT:
        pytest.skip("not valid syntax in this dialect")
    enforce_duckdb_read_only(sql)
    raise_if_not_read_only(sql)


@pytest.mark.parametrize("sql", ESCAPE_BYPASSES)
def test_escape_is_refused_without_file_roots(sql):
    with pytest.raises(ReadOnlyQueryError):
        enforce_duckdb_read_only(sql)
    with pytest.raises(ReadOnlyViolationError):
        raise_if_not_read_only(sql)


class TestFileRoots:
    """With ``file_roots`` the connection may read files — only literal paths
    inside those roots, the same rule the files / lakes connectors enforce."""

    def test_a_file_inside_a_root_is_readable(self, tmp_path):
        (tmp_path / "x.csv").write_text("a\n1\n")
        enforce_duckdb_read_only(
            f"SELECT * FROM read_csv('{tmp_path}/x.csv')", file_roots=[str(tmp_path)],
        )
        enforce_duckdb_read_only(
            f"SELECT * FROM '{tmp_path}/x.csv'", file_roots=[str(tmp_path)],
        )

    @pytest.mark.parametrize("path", ["/etc/passwd", "{root}/../../etc/passwd"])
    def test_a_file_outside_the_roots_is_refused(self, tmp_path, path):
        path = path.format(root=tmp_path)
        with pytest.raises(ReadOnlyQueryError):
            enforce_duckdb_read_only(
                f"SELECT * FROM read_csv('{path}')", file_roots=[str(tmp_path)],
            )

    def test_a_computed_path_is_refused(self, tmp_path):
        with pytest.raises(ReadOnlyQueryError):
            enforce_duckdb_read_only(
                f"SELECT * FROM read_csv('{tmp_path}/' || 'x.csv')",
                file_roots=[str(tmp_path)],
            )

    @pytest.mark.parametrize("sql", [
        "SELECT * FROM query('SELECT 1')",
        "SELECT getenv('HOME')",
        "SELECT * FROM postgres_scan('host=x', 'public', 't')",
    ])
    def test_roots_never_unlock_the_escapes(self, tmp_path, sql):
        with pytest.raises(ReadOnlyQueryError):
            enforce_duckdb_read_only(sql, file_roots=[str(tmp_path)])
