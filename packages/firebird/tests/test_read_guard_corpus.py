"""Firebird read-only guard: shared bypass corpus plus Firebird-specific cases.

Symptom that motivated this: generators advance outside transaction
control, so even Firebird's read-only transaction lets ``SELECT GEN_ID(g, 1)
FROM RDB$DATABASE`` burn sequence values — and the generic parser sees it
as an ordinary function call. Each attack below must be refused; each read
must still run.
"""

from __future__ import annotations

import logging

import pytest
from datalic_db_core.read_guard import ReadOnlyQueryError
from datalic_db_core.read_guard_corpus import BYPASS_ATTEMPTS, LEGITIMATE_READS

from datalic_firebird.read_guard import enforce_firebird_read_only, raise_if_not_read_only

DIALECT_BYPASSES = [
    "SELECT GEN_ID(order_gen, 1) FROM RDB$DATABASE",
    "SELECT gen_id(g, 100) AS x FROM t",
    "SELECT NEXT VALUE FOR order_seq FROM RDB$DATABASE",
    "SELECT RDB$SET_CONTEXT('USER_SESSION', 'k', 'v') FROM RDB$DATABASE",
    "SELECT RDB$PROFILER.START_SESSION('x') FROM RDB$DATABASE",
    "EXECUTE BLOCK AS BEGIN DELETE FROM t; END",
    "EXECUTE PROCEDURE p",
    "UPDATE OR INSERT INTO t (id) VALUES (1) MATCHING (id)",
    "SELECT * FROM t WITH LOCK",
    "SET TRANSACTION READ WRITE",
    "SET STATISTICS INDEX ix",
    "RECREATE TABLE t (a INT)",
    "SELECT FIRST 1 * FROM t; DELETE FROM t",
    "ALTER SEQUENCE s RESTART WITH 1",
    "SET GENERATOR g TO 0",
]

DIALECT_READS = [
    "SELECT * FROM t FETCH FIRST 10 ROWS ONLY",
    "SELECT a FROM t ORDER BY a OFFSET 5 ROWS FETCH NEXT 5 ROWS ONLY",
    "SELECT FIRST 10 * FROM t",
    "SELECT FIRST 10 SKIP 5 a FROM t ORDER BY a",
    "SELECT SKIP 5 a FROM t",
    "SELECT a FROM t ORDER BY a ROWS 10",
    "SELECT a FROM t ROWS 1 TO 10",
    "SELECT 1 FROM RDB$DATABASE",
    "SELECT RDB$RELATION_NAME FROM RDB$RELATIONS WHERE RDB$SYSTEM_FLAG = 0",
    "SELECT RDB$GET_CONTEXT('SYSTEM', 'ENGINE_VERSION') FROM RDB$DATABASE",
    "SELECT CURRENT_TIMESTAMP FROM RDB$DATABASE",
    "SELECT EXTRACT(YEAR FROM d), COUNT(*) FROM t GROUP BY 1",
    "SELECT 'GEN_ID(g, 1)' AS note FROM RDB$DATABASE",
]

# Portable reads whose ANSI spelling this dialect does not accept.
_NOT_THIS_DIALECT: set[str] = set()


@pytest.fixture(autouse=True)
def _quiet(caplog):
    caplog.set_level(logging.ERROR)


@pytest.mark.parametrize("sql", [*BYPASS_ATTEMPTS, *DIALECT_BYPASSES])
def test_bypass_is_refused(sql):
    with pytest.raises(ReadOnlyQueryError):
        enforce_firebird_read_only(sql)


@pytest.mark.parametrize("sql", DIALECT_BYPASSES)
def test_bypass_is_refused_with_the_canonical_read_only_error(sql):
    core = pytest.importorskip("datalic_db_core.read_only")
    with pytest.raises(core.ReadOnlyViolationError):
        raise_if_not_read_only(sql)


@pytest.mark.parametrize("sql", [*LEGITIMATE_READS, *DIALECT_READS])
def test_legitimate_read_is_accepted(sql):
    if sql in _NOT_THIS_DIALECT:
        pytest.skip("not valid syntax in this dialect")
    enforce_firebird_read_only(sql)


@pytest.mark.parametrize("sql,limited", [
    ("SELECT FIRST 3 * FROM t", True),
    ("SELECT * FROM t ROWS 3", True),
    ("SELECT * FROM t FETCH FIRST 3 ROWS ONLY", True),
    ("SELECT first_name FROM t", False),
])
def test_legacy_row_limits_are_recognised(sql, limited):
    assert enforce_firebird_read_only(sql).has_row_limit is limited
