"""Vertica read-only guard: shared bypass corpus plus Vertica-specific cases.

Symptom that motivated this: Vertica administers itself through
meta-functions called from a plain SELECT (``SELECT CLOSE_ALL_SESSIONS()``,
``SELECT DROP_PARTITIONS(...)``, ``SELECT EXPORT_TABLES('/tmp/x', ...)``),
which a parser-only guard reads as an ordinary query. Each attack below
must be refused; each read must still run.
"""

from __future__ import annotations

import logging

import pytest
from datalic_db_core.read_guard import ReadOnlyQueryError
from datalic_db_core.read_guard_corpus import BYPASS_ATTEMPTS, LEGITIMATE_READS

from datalic_vertica.read_guard import enforce_vertica_read_only, raise_if_not_read_only

DIALECT_BYPASSES = [
    "SELECT CLOSE_ALL_SESSIONS()",
    "SELECT CLOSE_SESSION('s1')",
    "SELECT INTERRUPT_STATEMENT('s1', 1)",
    "SELECT PURGE()",
    "SELECT PURGE_TABLE('public.t')",
    "SELECT DROP_PARTITIONS('public.t', '2020', '2021')",
    "SELECT EXPORT_TABLES('/tmp/ddl.sql', 'public')",
    "SELECT EXPORT_OBJECTS('/tmp/x.sql', 'public.t')",
    "SELECT SET_CONFIG_PARAMETER('MaxClientSessions', 0)",
    "SELECT ANALYZE_STATISTICS('public.t')",
    "SELECT MAKE_AHM_NOW()",
    "SELECT DO_TM_TASK('mergeout')",
    "SELECT COPY_TABLE('t', 't2')",
    "SELECT SWAP_PARTITIONS_BETWEEN_TABLES('a', 1, 2, 'b')",
    "SELECT COMPUTE_FLEXTABLE_KEYS('flex')",
    "SELECT LINEAR_REG('m', 't', 'y', 'x')",
    "SELECT KMEANS('m', 't', '*', 3)",
    "SELECT SHUTDOWN()",
    "SELECT NEXTVAL('my_seq')",
    "SELECT my_seq.NEXTVAL FROM dual",
    "SELECT a FROM t WHERE a > (SELECT DROP_PARTITIONS('t', '1', '2'))",
    "EXPLAIN SELECT CLOSE_ALL_SESSIONS()",
    "EXPLAIN VERBOSE SELECT PURGE()",
    "EXPORT TO PARQUET (directory = '/tmp/x') AS SELECT * FROM t",
    "COPY t FROM '/tmp/x.csv'",
    "CONNECT TO VERTICA db USER u PASSWORD 'p' ON 'h', 5433",
    "SET SESSION CHARACTERISTICS AS TRANSACTION READ WRITE",
    "SET SESSION RUNTIMECAP NONE",
    "SELECT * FROM t TIMESERIES ts AS '1 hour' OVER (ORDER BY t)",
    "SELECT * INTO TEMP t2 FROM t",
]

DIALECT_READS = [
    "SELECT * FROM public.t LIMIT 10",
    "SELECT a::INT, DATE_TRUNC('month', ts) FROM t",
    "SELECT APPROXIMATE_COUNT_DISTINCT(a) FROM t",
    "SELECT a FROM t WHERE b ILIKE '%x%' ORDER BY a LIMIT 5 OFFSET 10",
    "SELECT my_seq.CURRVAL FROM dual",
    "SELECT VERSION()",
    "SELECT TIMESTAMPDIFF('day', a, b) FROM t",
    "EXPLAIN SELECT * FROM t",
    "SELECT 'CLOSE_ALL_SESSIONS()' AS note",
    "SELECT settings, set_name FROM t",
]

# Portable reads whose ANSI spelling this dialect does not accept.
_NOT_THIS_DIALECT: set[str] = set()


@pytest.fixture(autouse=True)
def _quiet(caplog):
    caplog.set_level(logging.ERROR)


@pytest.mark.parametrize("sql", [*BYPASS_ATTEMPTS, *DIALECT_BYPASSES])
def test_bypass_is_refused(sql):
    with pytest.raises(ReadOnlyQueryError):
        enforce_vertica_read_only(sql)


@pytest.mark.parametrize("sql", DIALECT_BYPASSES)
def test_bypass_is_refused_with_the_canonical_read_only_error(sql):
    core = pytest.importorskip("datalic_db_core.read_only")
    with pytest.raises(core.ReadOnlyViolationError):
        raise_if_not_read_only(sql)


@pytest.mark.parametrize("sql", [*LEGITIMATE_READS, *DIALECT_READS])
def test_legitimate_read_is_accepted(sql):
    if sql in _NOT_THIS_DIALECT:
        pytest.skip("not valid syntax in this dialect")
    enforce_vertica_read_only(sql)
