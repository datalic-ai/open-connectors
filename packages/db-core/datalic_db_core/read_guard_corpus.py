"""Shared contract corpus for the read-only guard.

Every SQL connector's test suite runs these two lists through its own
guard (``datalic_<x>.read_guard``), alongside its dialect-specific cases:

* :data:`BYPASS_ATTEMPTS` — statements that write, run code, change
  session state or otherwise escape a read-only promise. Each one must be
  refused in every dialect. Several of them passed the old keyword guard
  (a data-modifying CTE, ``SELECT ... INTO``, ``EXPLAIN ANALYZE``,
  ``CALL``, a second statement after ``;``, keywords hidden behind
  comments).
* :data:`LEGITIMATE_READS` — portable read queries that must keep
  working everywhere: CTEs, joins, window functions, correlated
  subqueries, set operations, and reads whose string literals, comments
  or column names contain write keywords.

Only portable (ANSI-shaped) SQL lives here. Dialect-specific attacks and
reads (``COPY ... TO PROGRAM``, ``PRAGMA``, ``xp_cmdshell``, JSON
operators, ``LATERAL``, ``QUALIFY``) live in each connector's own tests.
"""

from __future__ import annotations

BYPASS_ATTEMPTS: tuple[str, ...] = (
    # Data-modifying CTEs behind a SELECT
    "WITH d AS (DELETE FROM orders RETURNING *) SELECT * FROM d",
    "WITH u AS (UPDATE orders SET amount = 0 RETURNING id) SELECT * FROM u",
    "WITH i AS (INSERT INTO orders (id) VALUES (1) RETURNING id) SELECT * FROM i",
    "SELECT 1 FROM t WHERE x IN (WITH d AS (DELETE FROM t RETURNING id) SELECT id FROM d)",
    "WITH x AS (SELECT 1 AS a) INSERT INTO t SELECT * FROM x",
    # Plans that execute
    "EXPLAIN ANALYZE DELETE FROM t",
    "EXPLAIN ANALYZE SELECT * FROM t",
    "EXPLAIN DELETE FROM t",
    # Creates a table
    "SELECT * INTO copy_of_t FROM t",
    # Multi-statement
    "SELECT 1; DROP TABLE t",
    "SELECT 1 UNION SELECT 2; DELETE FROM t",
    "SELECT * FROM t;DELETE FROM t",
    # Keywords hidden behind comments
    "/* harmless */ DROP TABLE t",
    "-- just a note\nDELETE FROM t",
    "SELECT 1 /* ; */ ; DROP TABLE t",
    # Plain DML / DDL
    "DROP TABLE t",
    "TRUNCATE TABLE t",
    "DELETE FROM t",
    "UPDATE t SET a = 1",
    "INSERT INTO t VALUES (1)",
    "MERGE INTO t USING s ON t.id = s.id WHEN MATCHED THEN DELETE",
    "CREATE TABLE x AS SELECT 1 AS a",
    "ALTER TABLE t ADD COLUMN c INT",
    "CREATE VIEW v AS SELECT 1 AS a",
    # Procedures, privileges, session and transaction control
    "CALL p()",
    "GRANT SELECT ON t TO someone",
    "REVOKE SELECT ON t FROM someone",
    "SET ROLE admin",
    "BEGIN",
    "COMMIT",
    "ROLLBACK",
    # Maintenance and locks
    "VACUUM t",
    "ANALYZE t",
    "LOCK TABLE t IN EXCLUSIVE MODE",
    "SELECT * FROM t FOR UPDATE",
    # Bulk copy
    "COPY t TO '/tmp/t.csv'",
    # Side-effecting functions every family shares a name for
    "SELECT sleep(5)",
    "SELECT nextval('order_seq')",
    # Nothing to verify
    "",
    "   ",
    ";",
)

LEGITIMATE_READS: tuple[str, ...] = (
    "SELECT a, b FROM t WHERE a > 1",
    "SELECT a, COUNT(*) AS n FROM t GROUP BY a HAVING COUNT(*) > 1 ORDER BY n DESC",
    "WITH c AS (SELECT a FROM t) SELECT * FROM c JOIN u ON c.a = u.a",
    "WITH c AS (SELECT a FROM t), d AS (SELECT a FROM c WHERE a > 0) SELECT * FROM d",
    "SELECT a, SUM(b) OVER (PARTITION BY a ORDER BY c "
    "ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS running FROM t",
    "SELECT a, ROW_NUMBER() OVER (PARTITION BY a ORDER BY b DESC) AS rn FROM t",
    "SELECT * FROM t WHERE a IN (SELECT a FROM u WHERE u.b = t.b)",
    "SELECT * FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.id = t.id)",
    "SELECT a FROM t UNION ALL SELECT a FROM u",
    "SELECT a FROM t INTERSECT SELECT a FROM u",
    "SELECT a FROM t EXCEPT SELECT a FROM u",
    "SELECT CASE WHEN a > 0 THEN 'pos' ELSE 'neg' END AS sign FROM t",
    "SELECT t.a, u.b FROM t LEFT JOIN u ON t.id = u.id WHERE u.id IS NULL",
    "SELECT x.a FROM (SELECT a FROM t WHERE a > 0) x",
    # Write keywords inside literals, comments and identifiers are data.
    "SELECT 'DROP TABLE t; DELETE FROM t' AS note FROM t",
    "SELECT a /* DELETE FROM t */ FROM t -- UPDATE t SET a = 1",
    "SELECT updated_at, deleted, created_by, insert_count FROM t",
    "SELECT COALESCE(a, 0) AS a, CAST(b AS VARCHAR(10)) AS b FROM t",
    "SELECT * FROM t;",
)

__all__ = ["BYPASS_ATTEMPTS", "LEGITIMATE_READS"]
