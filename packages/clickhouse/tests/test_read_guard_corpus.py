"""ClickHouse read-only guard: shared bypass corpus plus ClickHouse-specific cases.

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

from datalic_clickhouse.read_guard import enforce_clickhouse_read_only, raise_if_not_read_only

DIALECT_BYPASSES = [
    'SELECT sleep(3)',
    'SELECT sleepEachRow(1) FROM numbers(10)',
    "SELECT * FROM executable('evil.sh', 'TSV', 'x String')",
    "SELECT * FROM file('/etc/passwd', 'LineAsString')",
    "SELECT * FROM url('http://169.254.169.254/', 'CSV', 'x String')",
    "INSERT INTO FUNCTION remote('h', db.t) VALUES (1)",
    'OPTIMIZE TABLE t FINAL',
    'SYSTEM DROP DNS CACHE',
    'ALTER TABLE t DELETE WHERE 1',
    'KILL QUERY WHERE 1',
    'SET max_memory_usage = 1',
]

DIALECT_READS = [
    'SELECT * FROM t FINAL WHERE a > 1 SETTINGS max_threads = 4',
    'SELECT uniqExact(user_id), quantile(0.9)(latency) FROM events',
    'SELECT arrayJoin([1, 2, 3]) AS x',
    "SELECT * FROM remote('replica:9000', db.t)",
    'SHOW TABLES',
]

# Portable reads whose ANSI spelling this dialect does not accept.
_NOT_THIS_DIALECT: set[str] = set()


@pytest.fixture(autouse=True)
def _quiet(caplog):
    caplog.set_level(logging.ERROR)


@pytest.mark.parametrize("sql", [*BYPASS_ATTEMPTS, *DIALECT_BYPASSES])
def test_bypass_is_refused(sql):
    with pytest.raises(ReadOnlyQueryError):
        enforce_clickhouse_read_only(sql)


@pytest.mark.parametrize("sql", DIALECT_BYPASSES)
def test_bypass_is_refused_with_the_canonical_read_only_error(sql):
    with pytest.raises(ReadOnlyViolationError):
        raise_if_not_read_only(sql)


@pytest.mark.parametrize("sql", [*LEGITIMATE_READS, *DIALECT_READS])
def test_legitimate_read_is_accepted(sql):
    if sql in _NOT_THIS_DIALECT:
        pytest.skip("not valid syntax in this dialect")
    enforce_clickhouse_read_only(sql)
    raise_if_not_read_only(sql)
