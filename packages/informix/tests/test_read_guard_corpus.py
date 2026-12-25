"""Informix read-only guard: shared bypass corpus plus Informix-specific cases.

Symptom that motivated this: sqlglot has no Informix dialect, so the guard
parses with the generic ANSI parser — which reads ``seq.NEXTVAL`` as a
harmless column and knows nothing of ``SELECT ... INTO TEMP``, the SQL admin
API or the smart-large-object file functions. Each attack below must be
refused; each read must still run.
"""

from __future__ import annotations

import logging

import pytest
from datalic_db_core.read_guard import ReadOnlyQueryError
from datalic_db_core.read_guard_corpus import BYPASS_ATTEMPTS, LEGITIMATE_READS

from datalic_informix.read_guard import enforce_informix_read_only, raise_if_not_read_only

DIALECT_BYPASSES = [
    "EXPLAIN SELECT * FROM t",
    "SELECT * FROM t INTO TEMP copy_t WITH NO LOG",
    "SELECT * FROM t INTO EXTERNAL ext USING (DATAFILES ('DISK:/tmp/x'))",
    "SELECT * FROM t INTO SCRATCH s",
    "SELECT order_seq.NEXTVAL FROM systables WHERE tabid = 1",
    "SELECT FIRST 1 s.nextval FROM systables WHERE tabid = 1",
    "EXECUTE FUNCTION sysadmin:task('drop dbspace', 'x')",
    "EXECUTE PROCEDURE p()",
    "SELECT sysadmin:task('onmode', 'k') FROM systables WHERE tabid = 1",
    "SELECT task('create dbspace', 'x') FROM systables WHERE tabid = 1",
    "SELECT admin('check extents') FROM systables WHERE tabid = 1",
    "SELECT LOTOFILE(doc, '/tmp/out', 'server') FROM t",
    "SELECT FILETOCLOB('/etc/passwd', 'server') FROM systables WHERE tabid = 1",
    "SELECT sqlj.install_jar('file:/x.jar', 'j') FROM systables WHERE tabid = 1",
    "SELECT * FROM otherdb:t",
    "UPDATE STATISTICS FOR TABLE t",
    "SET ISOLATION TO DIRTY READ",
    "BEGIN WORK",
    "SELECT FIRST 10 * FROM t; DELETE FROM t",
    "SELECT SKIP 1 FIRST 1 * FROM t FOR UPDATE",
    "LOAD FROM '/tmp/x' INSERT INTO t",
    "UNLOAD TO '/tmp/x' SELECT * FROM t",
]

DIALECT_READS = [
    "SELECT FIRST 10 * FROM t",
    "SELECT SKIP 5 FIRST 10 a, b FROM t ORDER BY a",
    "SELECT LIMIT 3 a FROM t",
    "SELECT SKIP 2 a FROM t",
    "SELECT 1 FROM systables WHERE tabid = 1",
    "SELECT tabname, owner FROM systables WHERE tabid >= 100",
    "SELECT NVL(a, 0), DECODE(b, 1, 'one', 'other') FROM t",
    "SELECT MDY(1, 2, 2020) FROM systables WHERE tabid = 1",
    "SELECT a::INTEGER FROM t",
    "SELECT order_seq.CURRVAL FROM systables WHERE tabid = 1",
    "SELECT 'INTO TEMP x' AS note FROM t",
]

# Portable reads whose ANSI spelling this dialect does not accept.
_NOT_THIS_DIALECT: set[str] = set()


@pytest.fixture(autouse=True)
def _quiet(caplog):
    caplog.set_level(logging.ERROR)


@pytest.mark.parametrize("sql", [*BYPASS_ATTEMPTS, *DIALECT_BYPASSES])
def test_bypass_is_refused(sql):
    with pytest.raises(ReadOnlyQueryError):
        enforce_informix_read_only(sql)


@pytest.mark.parametrize("sql", DIALECT_BYPASSES)
def test_bypass_is_refused_with_the_canonical_read_only_error(sql):
    core = pytest.importorskip("datalic_db_core.read_only")
    with pytest.raises(core.ReadOnlyViolationError):
        raise_if_not_read_only(sql)


@pytest.mark.parametrize("sql", [*LEGITIMATE_READS, *DIALECT_READS])
def test_legitimate_read_is_accepted(sql):
    if sql in _NOT_THIS_DIALECT:
        pytest.skip("not valid syntax in this dialect")
    enforce_informix_read_only(sql)


@pytest.mark.parametrize("sql,limited", [
    ("SELECT FIRST 10 * FROM t", True),
    ("SELECT SKIP 3 * FROM t", True),
    ("SELECT * FROM t", False),
    ("SELECT first_name FROM t", False),
])
def test_projection_clause_limit_is_recognised(sql, limited):
    assert enforce_informix_read_only(sql).has_row_limit is limited
