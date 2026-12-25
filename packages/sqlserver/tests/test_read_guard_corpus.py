"""SQL Server read-only guard: shared bypass corpus plus SQL Server-specific cases.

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

from datalic_sqlserver.read_guard import enforce_mssql_read_only, raise_if_not_read_only

DIALECT_BYPASSES = [
    "EXEC xp_cmdshell 'dir'",
    "EXECUTE sp_configure 'x', 1",
    "EXEC ('DROP TABLE t')",
    'SELECT * INTO #tmp FROM t',
    'SELECT * INTO dbo.copy FROM t',
    "WAITFOR DELAY '00:00:10'",
    "BULK INSERT t FROM 'c:\\x.csv'",
    "SELECT * FROM OPENROWSET('SQLNCLI', 'Server=x;', 'DELETE FROM t')",
    "SELECT * FROM OPENQUERY(linked, 'DELETE FROM t')",
    'DBCC FREEPROCCACHE',
    'KILL 52',
    'SHUTDOWN',
    "BACKUP DATABASE d TO DISK = 'x'",
    'SELECT 1; EXEC sp_who',
]

DIALECT_READS = [
    'SELECT TOP 10 [order id], amount FROM [dbo].[orders] WITH (NOLOCK) ORDER BY amount DESC',
    "SELECT a, STRING_AGG(b, ',') WITHIN GROUP (ORDER BY b) FROM t GROUP BY a",
    'SELECT * FROM t ORDER BY a OFFSET 10 ROWS FETCH NEXT 5 ROWS ONLY',
    'SELECT o.id, x.n FROM orders o CROSS APPLY (SELECT COUNT(*) AS n FROM items i WHERE i.oid = o.id) x',
    "SELECT JSON_VALUE(doc, '$.a') FROM t",
]

# Portable reads whose ANSI spelling this dialect does not accept.
_NOT_THIS_DIALECT: set[str] = set()


@pytest.fixture(autouse=True)
def _quiet(caplog):
    caplog.set_level(logging.ERROR)


@pytest.mark.parametrize("sql", [*BYPASS_ATTEMPTS, *DIALECT_BYPASSES])
def test_bypass_is_refused(sql):
    with pytest.raises(ReadOnlyQueryError):
        enforce_mssql_read_only(sql)


@pytest.mark.parametrize("sql", DIALECT_BYPASSES)
def test_bypass_is_refused_with_the_canonical_read_only_error(sql):
    with pytest.raises(ReadOnlyViolationError):
        raise_if_not_read_only(sql)


@pytest.mark.parametrize("sql", [*LEGITIMATE_READS, *DIALECT_READS])
def test_legitimate_read_is_accepted(sql):
    if sql in _NOT_THIS_DIALECT:
        pytest.skip("not valid syntax in this dialect")
    enforce_mssql_read_only(sql)
    raise_if_not_read_only(sql)
