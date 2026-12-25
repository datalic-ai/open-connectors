"""Exasol read-only guard: shared bypass corpus plus Exasol-specific cases.

Symptom that motivated this: Exasol can pull data in or push it out from
inside a query (``SELECT * FROM (IMPORT FROM JDBC ...)``) and runs scripts
and session commands that a keyword guard does not know. Each attack below
must be refused; each read must still run.
"""

from __future__ import annotations

import logging

import pytest
from datalic_db_core.read_guard import ReadOnlyQueryError
from datalic_db_core.read_guard_corpus import BYPASS_ATTEMPTS, LEGITIMATE_READS

from datalic_exasol.read_guard import enforce_exasol_read_only, raise_if_not_read_only

DIALECT_BYPASSES = [
    "SELECT * FROM (IMPORT FROM JDBC AT my_conn STATEMENT 'select 1')",
    "SELECT * FROM (IMPORT FROM EXA AT 'host:8563' USER 'u' IDENTIFIED BY 'p' TABLE t)",
    "IMPORT INTO t FROM CSV AT 'http://example.invalid' FILE 'a.csv'",
    "EXPORT t INTO CSV AT 'http://example.invalid' FILE 'a.csv'",
    "EXECUTE SCRIPT s.cleanup()",
    "OPEN SCHEMA other",
    "CLOSE SCHEMA",
    "KILL SESSION 5",
    "FLUSH STATISTICS",
    "PRELOAD TABLE t",
    "RECOMPRESS TABLE t",
    "REORGANIZE TABLE t",
    "ALTER SESSION SET QUERY_TIMEOUT = 0",
    "SELECT * FROM t PREFERRING HIGH a",
    "MERGE INTO t USING s ON t.id = s.id WHEN MATCHED THEN DELETE",
    "SELECT EXA_TOOLBOX.X(1)",
]

DIALECT_READS = [
    "SELECT * FROM t LIMIT 10",
    "SELECT * FROM t WHERE a > 1 LIMIT 5 OFFSET 5",
    "SELECT a FROM t QUALIFY ROW_NUMBER() OVER (ORDER BY a) <= 3",
    "SELECT ADD_DAYS(CURRENT_DATE, -7)",
    "SELECT CURRENT_DATE - 7 FROM DUAL",
    "SELECT GROUP_CONCAT(a) FROM t",
    "SELECT TO_CHAR(d, 'YYYY-MM') FROM t",
    "SELECT a FROM t CONNECT BY PRIOR id = parent",
    "SELECT * FROM EXA_ALL_TABLES",
    "SELECT 'IMPORT INTO t' AS note",
]

# Portable reads whose ANSI spelling this dialect does not accept.
_NOT_THIS_DIALECT: set[str] = set()


@pytest.fixture(autouse=True)
def _quiet(caplog):
    caplog.set_level(logging.ERROR)


@pytest.mark.parametrize("sql", [*BYPASS_ATTEMPTS, *DIALECT_BYPASSES])
def test_bypass_is_refused(sql):
    with pytest.raises(ReadOnlyQueryError):
        enforce_exasol_read_only(sql)


@pytest.mark.parametrize("sql", DIALECT_BYPASSES)
def test_bypass_is_refused_with_the_canonical_read_only_error(sql):
    core = pytest.importorskip("datalic_db_core.read_only")
    with pytest.raises(core.ReadOnlyViolationError):
        raise_if_not_read_only(sql)


@pytest.mark.parametrize("sql", [*LEGITIMATE_READS, *DIALECT_READS])
def test_legitimate_read_is_accepted(sql):
    if sql in _NOT_THIS_DIALECT:
        pytest.skip("not valid syntax in this dialect")
    enforce_exasol_read_only(sql)
