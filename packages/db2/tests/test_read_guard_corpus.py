"""Db2 read-only guard: shared bypass corpus plus Db2-specific cases.

Symptom that motivated this: sqlglot has no Db2 dialect, so a guard that
only parsed with a foreign dialect would accept Db2 syntax that writes
while looking like a SELECT (``FINAL TABLE (INSERT ...)``) or advances a
sequence. Each attack below must be refused; each read must still run.
"""

from __future__ import annotations

import logging

import pytest
from datalic_db_core.read_guard import ReadOnlyQueryError
from datalic_db_core.read_guard_corpus import BYPASS_ATTEMPTS, LEGITIMATE_READS

from datalic_db2.read_guard import enforce_db2_read_only, raise_if_not_read_only

DIALECT_BYPASSES = [
    "EXPLAIN SELECT * FROM t",
    "SELECT * FROM FINAL TABLE (INSERT INTO t (a) VALUES (1))",
    "SELECT * FROM NEW TABLE (UPDATE t SET a = 1)",
    "SELECT * FROM OLD TABLE (DELETE FROM t)",
    "select * from final  table(insert into t values (1))",
    "SELECT c FROM t WHERE c IN (SELECT id FROM FINAL TABLE (INSERT INTO u VALUES (2)))",
    "SELECT NEXT VALUE FOR s FROM SYSIBM.SYSDUMMY1",
    "SELECT NEXTVAL FOR s FROM SYSIBM.SYSDUMMY1",
    "VALUES NEXT VALUE FOR s",
    "SELECT DBMS_LOCK.SLEEP(10) FROM SYSIBM.SYSDUMMY1",
    "SELECT SYSIBMADM.DBMS_PIPE.RECEIVE_MESSAGE('x', 10) FROM SYSIBM.SYSDUMMY1",
    "SELECT UTL_FILE.FOPEN('d', 'f', 'w') FROM SYSIBM.SYSDUMMY1",
    "CALL SYSPROC.ADMIN_CMD('REORG TABLE t')",
    "SELECT * FROM TABLE(SYSPROC.ADMIN_CMD('PRUNE HISTORY 2020')) AS x",
    "SELECT WLM_CANCEL_ACTIVITY(1, 2, 3) FROM SYSIBM.SYSDUMMY1",
    "SELECT * FROM t WITH UR; DELETE FROM t",
    "SELECT * FROM t FOR UPDATE WITH RS",
    "EXPLAIN PLAN FOR SELECT * FROM t",
    "SET CURRENT SCHEMA = x",
    "BEGIN ATOMIC DELETE FROM t; END",
    "REFRESH TABLE mqt",
    "DECLARE GLOBAL TEMPORARY TABLE x (a INT)",
    "SELECT * FROM t WITH RS USE AND KEEP EXCLUSIVE LOCKS",
]

DIALECT_READS = [
    "SELECT * FROM t FETCH FIRST 10 ROWS ONLY",
    "SELECT a FROM t ORDER BY a OFFSET 5 ROWS FETCH NEXT 5 ROWS ONLY",
    "SELECT CURRENT_TIMESTAMP FROM SYSIBM.SYSDUMMY1",
    "VALUES 1",
    "SELECT * FROM t WITH UR",
    "SELECT * FROM t FOR READ ONLY",
    "SELECT * FROM t FOR FETCH ONLY WITH CS",
    "SELECT * FROM TABLE(MON_GET_CONNECTION(NULL, -2)) AS c",
    "SELECT LISTAGG(a, ',') WITHIN GROUP (ORDER BY a) FROM t",
    "SELECT ADD_DAYS(CURRENT_DATE, -7) FROM SYSIBM.SYSDUMMY1",
    "SELECT VARCHAR_FORMAT(ts, 'YYYY-MM') AS m, STDDEV_SAMP(x) FROM t GROUP BY VARCHAR_FORMAT(ts, 'YYYY-MM')",
    'SELECT "MixedCase" FROM "SCHEMA"."TABLE"',
    "SELECT 'FINAL TABLE (INSERT INTO t VALUES (1))' AS note FROM SYSIBM.SYSDUMMY1",
    "SELECT * FROM t WITH UR;",
]

# Portable reads whose ANSI spelling this dialect does not accept.
_NOT_THIS_DIALECT: set[str] = set()


@pytest.fixture(autouse=True)
def _quiet(caplog):
    caplog.set_level(logging.ERROR)


@pytest.mark.parametrize("sql", [*BYPASS_ATTEMPTS, *DIALECT_BYPASSES])
def test_bypass_is_refused(sql):
    with pytest.raises(ReadOnlyQueryError):
        enforce_db2_read_only(sql)


@pytest.mark.parametrize("sql", DIALECT_BYPASSES)
def test_bypass_is_refused_with_the_canonical_read_only_error(sql):
    core = pytest.importorskip("datalic_db_core.read_only")
    ReadOnlyViolationError = core.ReadOnlyViolationError

    with pytest.raises(ReadOnlyViolationError):
        raise_if_not_read_only(sql)


@pytest.mark.parametrize("sql", [*LEGITIMATE_READS, *DIALECT_READS])
def test_legitimate_read_is_accepted(sql):
    if sql in _NOT_THIS_DIALECT:
        pytest.skip("not valid syntax in this dialect")
    enforce_db2_read_only(sql)


def test_isolation_clause_is_kept_as_suffix():
    checked = enforce_db2_read_only("SELECT * FROM t WITH UR;")
    assert checked.body == "SELECT * FROM t"
    assert checked.suffix == " WITH UR"
