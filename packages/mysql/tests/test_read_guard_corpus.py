"""MySQL read-only guard: shared bypass corpus plus MySQL-specific cases.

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

from datalic_mysql.read_guard import enforce_mysql_read_only, raise_if_not_read_only

DIALECT_BYPASSES = [
    'SELECT SLEEP(10)',
    "SELECT BENCHMARK(100000000, MD5('x'))",
    "SELECT GET_LOCK('x', 10)",
    "SELECT LOAD_FILE('/etc/passwd')",
    "SELECT * FROM t INTO OUTFILE '/tmp/x'",
    'SELECT * INTO @v FROM t',
    "LOAD DATA INFILE '/tmp/x' INTO TABLE t",
    'REPLACE INTO t VALUES (1)',
    'INSERT INTO t VALUES (1) ON DUPLICATE KEY UPDATE a = 1',
    'HANDLER t OPEN',
    'SELECT * FROM t LOCK IN SHARE MODE',
    'LOCK TABLES t WRITE',
    'SET GLOBAL max_connections = 1',
    'EXPLAIN ANALYZE SELECT * FROM t',
]

DIALECT_READS = [
    "SELECT `order id`, JSON_EXTRACT(doc, '$.a') FROM `t` WHERE doc->>'$.b' = 'x'",
    "SELECT a, GROUP_CONCAT(b ORDER BY b SEPARATOR ',') FROM t GROUP BY a",
    'SELECT a, ROW_NUMBER() OVER w FROM t WINDOW w AS (PARTITION BY a ORDER BY b)',
    'SHOW TABLES',
    'DESCRIBE t',
    'EXPLAIN SELECT * FROM t',
    'SELECT * FROM t LIMIT 10, 5',
]

# Portable reads whose ANSI spelling this dialect does not accept.
_NOT_THIS_DIALECT: set[str] = set()


@pytest.fixture(autouse=True)
def _quiet(caplog):
    caplog.set_level(logging.ERROR)


@pytest.mark.parametrize("sql", [*BYPASS_ATTEMPTS, *DIALECT_BYPASSES])
def test_bypass_is_refused(sql):
    with pytest.raises(ReadOnlyQueryError):
        enforce_mysql_read_only(sql)


@pytest.mark.parametrize("sql", DIALECT_BYPASSES)
def test_bypass_is_refused_with_the_canonical_read_only_error(sql):
    with pytest.raises(ReadOnlyViolationError):
        raise_if_not_read_only(sql)


@pytest.mark.parametrize("sql", [*LEGITIMATE_READS, *DIALECT_READS])
def test_legitimate_read_is_accepted(sql):
    if sql in _NOT_THIS_DIALECT:
        pytest.skip("not valid syntax in this dialect")
    enforce_mysql_read_only(sql)
    raise_if_not_read_only(sql)
