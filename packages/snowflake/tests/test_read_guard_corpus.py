"""Snowflake read-only guard: shared bypass corpus plus Snowflake-specific cases.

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

from datalic_snowflake.read_guard import enforce_snowflake_read_only, raise_if_not_read_only

DIALECT_BYPASSES = [
    'COPY INTO @stage FROM t',
    'COPY INTO t FROM @stage',
    "SELECT SYSTEM$CANCEL_QUERY('01a')",
    'SELECT SYSTEM$ABORT_SESSION(1)',
    'SELECT SYSTEM$WAIT(60)',
    'CALL proc()',
    'UNDROP TABLE t',
    'USE ROLE ACCOUNTADMIN',
    'CREATE OR REPLACE TABLE x CLONE t',
    'ALTER WAREHOUSE w SUSPEND',
    "EXECUTE IMMEDIATE 'DROP TABLE t'",
]

DIALECT_READS = [
    'SELECT * FROM t QUALIFY ROW_NUMBER() OVER (PARTITION BY a ORDER BY b DESC) = 1',
    'SELECT v:customer.name::string FROM raw',
    'SELECT f.value FROM t, LATERAL FLATTEN(input => t.arr) f',
    'SELECT * FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()))',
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
        enforce_snowflake_read_only(sql)


@pytest.mark.parametrize("sql", DIALECT_BYPASSES)
def test_bypass_is_refused_with_the_canonical_read_only_error(sql):
    with pytest.raises(ReadOnlyViolationError):
        raise_if_not_read_only(sql)


@pytest.mark.parametrize("sql", [*LEGITIMATE_READS, *DIALECT_READS])
def test_legitimate_read_is_accepted(sql):
    if sql in _NOT_THIS_DIALECT:
        pytest.skip("not valid syntax in this dialect")
    enforce_snowflake_read_only(sql)
    raise_if_not_read_only(sql)
