"""Databricks read-only guard: shared bypass corpus plus Databricks-specific cases.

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

from datalic_databricks.read_guard import enforce_databricks_read_only, raise_if_not_read_only

DIALECT_BYPASSES = [
    "SELECT reflect('java.lang.Runtime', 'getRuntime')",
    "SELECT java_method('java.lang.System', 'exit', 0)",
    "COPY INTO t FROM 's3://x'",
    'OPTIMIZE t',
    'VACUUM t',
    'INSERT OVERWRITE t SELECT * FROM s',
    'CACHE TABLE t',
    'REFRESH TABLE t',
    'MERGE INTO t USING s ON t.id = s.id WHEN MATCHED THEN DELETE',
    'SET spark.sql.x = 1',
]

DIALECT_READS = [
    'SELECT * FROM cat.sch.t QUALIFY row_number() OVER (PARTITION BY a ORDER BY b) = 1',
    'SELECT explode(arr) AS x FROM t',
    "SELECT get_json_object(doc, '$.a') FROM t",
    'SHOW TABLES',
]

# Portable reads whose ANSI spelling this dialect does not accept.
_NOT_THIS_DIALECT: set[str] = set()


@pytest.fixture(autouse=True)
def _quiet(caplog):
    caplog.set_level(logging.ERROR)


@pytest.mark.parametrize("sql", [*BYPASS_ATTEMPTS, *DIALECT_BYPASSES])
def test_bypass_is_refused(sql):
    with pytest.raises(ReadOnlyQueryError):
        enforce_databricks_read_only(sql)


@pytest.mark.parametrize("sql", DIALECT_BYPASSES)
def test_bypass_is_refused_with_the_canonical_read_only_error(sql):
    with pytest.raises(ReadOnlyViolationError):
        raise_if_not_read_only(sql)


@pytest.mark.parametrize("sql", [*LEGITIMATE_READS, *DIALECT_READS])
def test_legitimate_read_is_accepted(sql):
    if sql in _NOT_THIS_DIALECT:
        pytest.skip("not valid syntax in this dialect")
    enforce_databricks_read_only(sql)
    raise_if_not_read_only(sql)
