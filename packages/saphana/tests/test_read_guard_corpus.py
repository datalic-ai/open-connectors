"""SAP HANA read-only guard: shared bypass corpus plus HANA-specific cases.

Symptom that motivated this: sqlglot has no HANA dialect, so a guard that
only parsed with a foreign dialect would read ``seq.NEXTVAL`` as a column
and could not see HANA-only writes (``UPSERT``, ``DO BEGIN ... END``,
``EXPLAIN PLAN`` writing the plan table). Each attack below must be
refused; each read must still run.
"""

from __future__ import annotations

import logging

import pytest
from datalic_db_core.read_guard import ReadOnlyQueryError
from datalic_db_core.read_guard_corpus import BYPASS_ATTEMPTS, LEGITIMATE_READS

from datalic_saphana.read_guard import enforce_hana_read_only, raise_if_not_read_only

DIALECT_BYPASSES = [
    "SELECT order_seq.NEXTVAL FROM DUMMY",
    "SELECT a FROM t WHERE id = (SELECT s.NEXTVAL FROM DUMMY)",
    "UPSERT t VALUES (1) WITH PRIMARY KEY",
    "REPLACE t VALUES (1) WITH PRIMARY KEY",
    "DO BEGIN DELETE FROM t; END",
    "CALL SYS.TRUNCATE_PREPROCESSOR_STATISTICS()",
    "EXPLAIN PLAN FOR SELECT * FROM t",
    "EXPLAIN PLAN SET STATEMENT_NAME = 'x' FOR SELECT * FROM t",
    "IMPORT FROM CSV FILE '/tmp/x.csv' INTO t",
    "EXPORT t AS CSV INTO '/tmp/out'",
    "LOAD t ALL",
    "UNLOAD t",
    "ALTER SYSTEM ALTER CONFIGURATION ('global.ini', 'SYSTEM') SET ('a', 'b') = 'c'",
    "SET SCHEMA other",
    "SET TRANSACTION READ WRITE",
    "SELECT * FROM t FOR UPDATE",
    "SELECT * FROM t WITH HINT (NO_INLINE); DELETE FROM t",
    "SELECT SQLSCRIPT_SYNC.SLEEP_SECONDS(10) FROM DUMMY",
    "MERGE DELTA OF t",
]

DIALECT_READS = [
    "SELECT TOP 10 * FROM \"SYS\".\"TABLES\"",
    "SELECT * FROM t LIMIT 10 OFFSET 20",
    "SELECT ADD_DAYS(CURRENT_DATE, -7) FROM DUMMY",
    "SELECT TO_VARCHAR(NOW(), 'YYYY-MM') FROM DUMMY",
    "SELECT IFNULL(a, 0), a || b FROM t",
    "SELECT STRING_AGG(a, ',') FROM t",
    "SELECT * FROM t WITH HINT (USE_OLAP_PLAN)",
    "SELECT * FROM M_TABLES WHERE SCHEMA_NAME = CURRENT_SCHEMA",
    "SELECT order_seq.CURRVAL FROM DUMMY",
    "SELECT 'UPSERT t VALUES (1)' AS note FROM DUMMY",
]

# Portable reads whose ANSI spelling this dialect does not accept.
_NOT_THIS_DIALECT: set[str] = set()


@pytest.fixture(autouse=True)
def _quiet(caplog):
    caplog.set_level(logging.ERROR)


@pytest.mark.parametrize("sql", [*BYPASS_ATTEMPTS, *DIALECT_BYPASSES])
def test_bypass_is_refused(sql):
    with pytest.raises(ReadOnlyQueryError):
        enforce_hana_read_only(sql)


@pytest.mark.parametrize("sql", DIALECT_BYPASSES)
def test_bypass_is_refused_with_the_canonical_read_only_error(sql):
    core = pytest.importorskip("datalic_db_core.read_only")
    with pytest.raises(core.ReadOnlyViolationError):
        raise_if_not_read_only(sql)


@pytest.mark.parametrize("sql", [*LEGITIMATE_READS, *DIALECT_READS])
def test_legitimate_read_is_accepted(sql):
    if sql in _NOT_THIS_DIALECT:
        pytest.skip("not valid syntax in this dialect")
    enforce_hana_read_only(sql)


def test_hint_is_kept_as_suffix_and_top_counts_as_limit():
    checked = enforce_hana_read_only("SELECT * FROM t WITH HINT (USE_OLAP_PLAN);")
    assert checked.body == "SELECT * FROM t" and checked.suffix == " WITH HINT (USE_OLAP_PLAN)"
    assert enforce_hana_read_only("SELECT TOP 5 * FROM t").has_row_limit
