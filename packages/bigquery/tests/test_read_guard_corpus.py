"""BigQuery read-only guard: shared bypass corpus plus BigQuery-specific cases.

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

from datalic_bigquery.read_guard import enforce_bigquery_read_only, raise_if_not_read_only

DIALECT_BYPASSES = [
    "EXPORT DATA OPTIONS(uri='gs://b/x-*.csv', format='CSV') AS SELECT * FROM t",
    'DECLARE x INT64',
    'BEGIN SELECT 1; END',
    'CALL `p.d.proc`()',
    'CREATE TEMP TABLE x AS SELECT 1',
    "SET @@dataset_id = 'd'",
    "EXECUTE IMMEDIATE 'DELETE FROM t WHERE true'",
    'DELETE FROM `p.d.t` WHERE true',
]

DIALECT_READS = [
    "SELECT * FROM `p.d.t` WHERE _PARTITIONDATE >= '2026-01-01'",
    'SELECT a, ARRAY_AGG(STRUCT(b, c)) FROM `p.d.t` GROUP BY a',
    'SELECT * FROM `p.d.t`, UNNEST(tags) AS tag',
    'SELECT * EXCEPT (secret) FROM `p.d.t`',
    'SELECT * FROM `p.d.t` QUALIFY ROW_NUMBER() OVER (PARTITION BY a ORDER BY b) = 1',
]

# Portable reads whose ANSI spelling this dialect does not accept.
_NOT_THIS_DIALECT: set[str] = {
    "SELECT a FROM t INTERSECT SELECT a FROM u",
    "SELECT a FROM t EXCEPT SELECT a FROM u",
}


@pytest.fixture(autouse=True)
def _quiet(caplog):
    caplog.set_level(logging.ERROR)


@pytest.mark.parametrize("sql", [*BYPASS_ATTEMPTS, *DIALECT_BYPASSES])
def test_bypass_is_refused(sql):
    with pytest.raises(ReadOnlyQueryError):
        enforce_bigquery_read_only(sql)


@pytest.mark.parametrize("sql", DIALECT_BYPASSES)
def test_bypass_is_refused_with_the_canonical_read_only_error(sql):
    with pytest.raises(ReadOnlyViolationError):
        raise_if_not_read_only(sql)


@pytest.mark.parametrize("sql", [*LEGITIMATE_READS, *DIALECT_READS])
def test_legitimate_read_is_accepted(sql):
    if sql in _NOT_THIS_DIALECT:
        pytest.skip("not valid syntax in this dialect")
    enforce_bigquery_read_only(sql)
    raise_if_not_read_only(sql)
