"""Teradata read-only guard: shared bypass corpus plus Teradata-specific cases.

Symptom that motivated this: Teradata reads often start with a
``LOCKING ROW FOR ACCESS`` modifier, which a plain guard refuses outright,
while ``SELECT SYSLIB.AbortSessions(...)`` logs other users off from what
parses as an ordinary SELECT. Each attack below must be refused; each read
must still run.
"""

from __future__ import annotations

import logging

import pytest
from datalic_db_core.read_guard import ReadOnlyQueryError
from datalic_db_core.read_guard_corpus import BYPASS_ATTEMPTS, LEGITIMATE_READS

from datalic_teradata.read_guard import enforce_teradata_read_only, raise_if_not_read_only

DIALECT_BYPASSES = [
    "SELECT SYSLIB.AbortSessions(1, 'someone', 0, 'Y', 'Y')",
    "SELECT * FROM TABLE (SYSLIB.AbortSessions(1, '*', 0, 'Y', 'Y')) AS a",
    "DEL FROM t",
    "DEL t ALL",
    "INS INTO t VALUES (1)",
    "UPD t SET a = 1",
    "EXEC my_macro",
    "EXECUTE my_macro(1)",
    "CALL db.proc(1)",
    "COLLECT STATISTICS ON t COLUMN a",
    "HELP TABLE t",
    "LOCKING TABLE t FOR WRITE SELECT * FROM t",
    "LOCKING ROW FOR EXCLUSIVE SELECT * FROM t",
    "LOCKING ROW FOR ACCESS DELETE FROM t",
    "LOCKING ROW FOR ACCESS SELECT 1; DEL FROM t",
    "CREATE VOLATILE TABLE v AS (SELECT 1 AS a) WITH DATA ON COMMIT PRESERVE ROWS",
    "DATABASE other_db",
    "SET SESSION DATABASE other_db",
    "BT",
    "ET",
    "MERGE INTO t USING s ON t.id = s.id WHEN MATCHED THEN UPDATE SET a = s.a",
    "EXPLAIN DEL FROM t",
]

DIALECT_READS = [
    "SEL * FROM t",
    "SELECT TOP 10 * FROM t ORDER BY a",
    "SELECT DISTINCT TOP 3 a FROM t",
    "SELECT * FROM t SAMPLE 10",
    "SELECT a FROM t QUALIFY ROW_NUMBER() OVER (PARTITION BY b ORDER BY c) <= 3",
    "LOCKING ROW FOR ACCESS SELECT * FROM t",
    "LOCK ROW FOR ACCESS SELECT * FROM t",
    "LOCKING TABLE db.t FOR ACCESS SELECT * FROM db.t",
    "SELECT * FROM db.t WHERE d > CURRENT_DATE - INTERVAL '7' DAY",
    "SELECT * FROM TABLE (SYSLIB.MonitorSession(-1, '*', 0)) AS m",
    "EXPLAIN SELECT * FROM t",
    "SHOW TABLE db.t",
    "SELECT ZEROIFNULL(a), CAST(b AS VARCHAR(10)) FROM t",
]

# Portable reads whose ANSI spelling this dialect does not accept.
_NOT_THIS_DIALECT: set[str] = set()


@pytest.fixture(autouse=True)
def _quiet(caplog):
    caplog.set_level(logging.ERROR)


@pytest.mark.parametrize("sql", [*BYPASS_ATTEMPTS, *DIALECT_BYPASSES])
def test_bypass_is_refused(sql):
    with pytest.raises(ReadOnlyQueryError):
        enforce_teradata_read_only(sql)


@pytest.mark.parametrize("sql", DIALECT_BYPASSES)
def test_bypass_is_refused_with_the_canonical_read_only_error(sql):
    core = pytest.importorskip("datalic_db_core.read_only")
    with pytest.raises(core.ReadOnlyViolationError):
        raise_if_not_read_only(sql)


@pytest.mark.parametrize("sql", [*LEGITIMATE_READS, *DIALECT_READS])
def test_legitimate_read_is_accepted(sql):
    if sql in _NOT_THIS_DIALECT:
        pytest.skip("not valid syntax in this dialect")
    enforce_teradata_read_only(sql)


def test_access_lock_is_kept_as_prefix():
    checked = enforce_teradata_read_only("locking row for access SELECT * FROM t;")
    assert checked.prefix == "locking row for access "
    assert checked.body == "SELECT * FROM t"
