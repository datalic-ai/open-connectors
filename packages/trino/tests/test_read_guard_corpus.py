"""Trino read-only guard: shared bypass corpus plus Trino-specific cases.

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

from datalic_trino.read_guard import enforce_trino_read_only, raise_if_not_read_only

DIALECT_BYPASSES = [
    'CREATE TABLE hive.s.x AS SELECT 1',
    'INSERT INTO hive.s.t SELECT * FROM x',
    "CALL system.sync_partition_metadata('s', 't', 'FULL')",
    "SET SESSION query_max_run_time = '1s'",
    'RESET SESSION x',
    'ALTER TABLE t EXECUTE optimize',
    'PREPARE p FROM DELETE FROM t',
    'EXECUTE p',
]

DIALECT_READS = [
    'SELECT * FROM hive.s.t CROSS JOIN UNNEST(arr) AS u(x)',
    'SELECT approx_distinct(a), approx_percentile(b, 0.5) FROM t',
    "SELECT json_extract_scalar(doc, '$.a') FROM t",
    'SHOW CATALOGS',
]

# Portable reads whose ANSI spelling this dialect does not accept.
_NOT_THIS_DIALECT: set[str] = set()


@pytest.fixture(autouse=True)
def _quiet(caplog):
    caplog.set_level(logging.ERROR)


@pytest.mark.parametrize("sql", [*BYPASS_ATTEMPTS, *DIALECT_BYPASSES])
def test_bypass_is_refused(sql):
    with pytest.raises(ReadOnlyQueryError):
        enforce_trino_read_only(sql)


@pytest.mark.parametrize("sql", DIALECT_BYPASSES)
def test_bypass_is_refused_with_the_canonical_read_only_error(sql):
    with pytest.raises(ReadOnlyViolationError):
        raise_if_not_read_only(sql)


@pytest.mark.parametrize("sql", [*LEGITIMATE_READS, *DIALECT_READS])
def test_legitimate_read_is_accepted(sql):
    if sql in _NOT_THIS_DIALECT:
        pytest.skip("not valid syntax in this dialect")
    enforce_trino_read_only(sql)
    raise_if_not_read_only(sql)
