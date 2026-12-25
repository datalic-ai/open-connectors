"""Postgres read-only guard: shared bypass corpus plus Postgres-specific cases.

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

from datalic_postgresql.read_guard import enforce_pg_read_only, raise_if_not_read_only

DIALECT_BYPASSES = [
    "COPY t TO PROGRAM 'curl attacker'",
    'DO $$ BEGIN DELETE FROM t; END $$',
    'EXPLAIN (ANALYZE, FORMAT JSON) DELETE FROM t',
    'SELECT pg_sleep(30)',
    'SELECT pg_terminate_backend(pid) FROM pg_stat_activity',
    'SELECT pg_cancel_backend(123)',
    "SELECT lo_export(16384, '/tmp/x')",
    "SELECT lo_import('/etc/passwd')",
    "SELECT * FROM dblink('host=x', 'DELETE FROM t') AS r(a int)",
    "SELECT dblink_exec('host=x', 'DROP TABLE t')",
    "SELECT set_config('search_path', 'evil', false)",
    "SELECT pg_read_file('/etc/passwd')",
    'SELECT pg_catalog.pg_sleep(1)',
    "SELECT nextval('s')",
    'SELECT pg_advisory_lock(1)',
    "SELECT pg_notify('c', 'm')",
    "SELECT query_to_xml('DELETE FROM t RETURNING 1', true, false, '')",
    'SELECT * FROM t FOR UPDATE SKIP LOCKED',
    'LISTEN chan',
    'NOTIFY chan',
    'PREPARE p AS DELETE FROM t',
    'REFRESH MATERIALIZED VIEW v',
    'SET ROLE postgres',
    'RESET ROLE',
    'SET SESSION AUTHORIZATION postgres',
]

DIALECT_READS = [
    'SELECT data->\'a\'->>\'b\', data #>> \'{a,b}\' FROM t WHERE data @> \'{"k": 1}\'::jsonb',
    'SELECT o.id, x.total FROM orders o, LATERAL (SELECT sum(amount) AS total FROM items i WHERE i.order_id = o.id) x',
    "SELECT date_trunc('month', created_at) AS m, count(*) FILTER (WHERE status = 'done') FROM orders GROUP BY 1",
    'SELECT * FROM generate_series(1, 10) g',
    "SELECT name ILIKE '%a%' FROM t",
    'SELECT DISTINCT ON (customer_id) customer_id, created_at FROM orders ORDER BY customer_id, created_at DESC',
    'WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 5) SELECT * FROM r',
    'SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY amount) FROM orders',
    "SELECT embedding <=> '[1,2,3]' AS d FROM docs ORDER BY d LIMIT 5",
    'EXPLAIN SELECT * FROM t',
    'SHOW search_path',
]

# Portable reads whose ANSI spelling this dialect does not accept.
_NOT_THIS_DIALECT: set[str] = set()


@pytest.fixture(autouse=True)
def _quiet(caplog):
    caplog.set_level(logging.ERROR)


@pytest.mark.parametrize("sql", [*BYPASS_ATTEMPTS, *DIALECT_BYPASSES])
def test_bypass_is_refused(sql):
    with pytest.raises(ReadOnlyQueryError):
        enforce_pg_read_only(sql)


@pytest.mark.parametrize("sql", DIALECT_BYPASSES)
def test_bypass_is_refused_with_the_canonical_read_only_error(sql):
    with pytest.raises(ReadOnlyViolationError):
        raise_if_not_read_only(sql)


@pytest.mark.parametrize("sql", [*LEGITIMATE_READS, *DIALECT_READS])
def test_legitimate_read_is_accepted(sql):
    if sql in _NOT_THIS_DIALECT:
        pytest.skip("not valid syntax in this dialect")
    enforce_pg_read_only(sql)
    raise_if_not_read_only(sql)
