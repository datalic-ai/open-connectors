"""Pinot read-only guard: shared bypass corpus plus Pinot-specific cases.

Symptom that motivated this: a keyword guard cannot see structure, and
Pinot adds its own escape hatches that look like reads — ``SET`` query
option prefixes and ``OPTION(...)`` suffixes (which change engines and
resource limits), ``INSERT ... FROM FILE`` ingestion, and ``groovy(...)``,
which evaluates a script on the server. Each attack below must be refused;
each read must still run, including when a refused keyword only appears
inside a string literal or comment.
"""

from __future__ import annotations

import logging

import pytest
from datalic_db_core.read_only import ReadOnlyViolationError
from datalic_db_core.read_guard import ReadOnlyQueryError
from datalic_db_core.read_guard_corpus import BYPASS_ATTEMPTS, LEGITIMATE_READS

from datalic_pinot.read_guard import enforce_pinot_read_only, raise_if_not_read_only

DIALECT_BYPASSES = [
    "SET useMultistageEngine=true; SELECT * FROM t",
    "SET timeoutMs = 999999999",
    "set maxExecutionThreads=64; select a from t",
    "SELECT * FROM t OPTION(timeoutMs=1)",
    "SELECT * FROM t LIMIT 10 option (skipUpsert=true)",
    "INSERT INTO t FROM FILE 's3://bucket/path/'",
    "SELECT groovy('{\"returnType\":\"INT\",\"isSingleValue\":true}', 'arg0 + 1', a) FROM t",
    "SELECT * FROM t WHERE x IN (SELECT GROOVY('{}', 'x') FROM u)",
    "/* SET */ SET a = 1",
]

DIALECT_READS = [
    "SELECT DISTINCTCOUNT(playerName) FROM baseballStats",
    "SELECT PERCENTILETDIGEST(homeRuns, 90) FROM baseballStats",
    'SELECT "playerName", SUM("runs") AS r FROM "baseballStats" '
    'GROUP BY "playerName" ORDER BY r DESC LIMIT 10',
    "SELECT DATETRUNC('DAY', ts) AS d, COUNT(*) FROM t GROUP BY DATETRUNC('DAY', ts) LIMIT 5",
    "SELECT * FROM t WHERE REGEXP_LIKE(name, '^A') LIMIT 10",
    "SELECT a FROM t LIMIT 10 OFFSET 5",
    "SELECT a FROM t LIMIT 5, 10",
    "SELECT CAST(a AS STRING) FROM t",
    "SELECT DISTINCTCOUNTHLL(a) FROM t",
    # Refused keywords inside literals / comments are data, not syntax.
    "SELECT 'SET a=1; OPTION(x=1) FROM FILE' AS note FROM t",
    "SELECT a /* SET timeoutMs=1 */ FROM t -- OPTION(x=1)",
    "SELECT settings, options FROM t",
]


@pytest.fixture(autouse=True)
def _quiet(caplog):
    caplog.set_level(logging.ERROR)


@pytest.mark.parametrize("sql", [*BYPASS_ATTEMPTS, *DIALECT_BYPASSES])
def test_bypass_is_refused(sql):
    with pytest.raises(ReadOnlyQueryError):
        enforce_pinot_read_only(sql)


@pytest.mark.parametrize("sql", DIALECT_BYPASSES)
def test_bypass_is_refused_with_the_canonical_read_only_error(sql):
    with pytest.raises(ReadOnlyViolationError):
        raise_if_not_read_only(sql)


@pytest.mark.parametrize("sql", [*LEGITIMATE_READS, *DIALECT_READS])
def test_legitimate_read_is_accepted(sql):
    enforce_pinot_read_only(sql)
    raise_if_not_read_only(sql)
