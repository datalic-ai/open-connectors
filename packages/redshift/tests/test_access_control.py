"""RS-1 — Redshift enforce_read_only tests."""

from __future__ import annotations

import pytest
from datalic_db_core.read_only import ReadOnlyViolationError

from datalic_redshift import RedshiftConnector


def _conn():
    return RedshiftConnector({"host": "h", "user": "u", "password": "p", "database": "db"})


class TestAnsi:
    @pytest.mark.parametrize("sql", [
        "INSERT INTO t VALUES (1)",
        "DELETE FROM users",
        "UPDATE t SET x=1",
        "DROP TABLE foo",
        "TRUNCATE TABLE foo",
        "ALTER TABLE t ADD c INT",
        "CREATE TABLE t (id INT)",
    ])
    def test_blocked(self, sql: str) -> None:
        with pytest.raises(ReadOnlyViolationError):
            _conn().enforce_read_only(sql)


class TestRedshiftSpecific:
    @pytest.mark.parametrize("sql", [
        "COPY t FROM 's3://bucket/data.csv' iam_role 'arn:aws:iam::...:role/x'",
        "UNLOAD ('SELECT * FROM t') TO 's3://bucket/'",
        "VACUUM",
        "VACUUM FULL t",
        "ANALYZE",
        "ANALYZE t",
        "REFRESH MATERIALIZED VIEW mv",
        "CALL my_proc(1)",
        "GRANT SELECT ON t TO u",
        "REVOKE INSERT ON t FROM u",
        "CREATE USER u WITH PASSWORD 'x'",
        "CREATE GROUP g",
        "DROP USER u",
        "CREATE EXTERNAL TABLE et (id INT) LOCATION 's3://...'",
        "CREATE EXTERNAL SCHEMA es FROM data catalog",
    ])
    def test_blocked(self, sql: str) -> None:
        with pytest.raises(ReadOnlyViolationError):
            _conn().enforce_read_only(sql)


class TestAllowed:
    @pytest.mark.parametrize("sql", [
        "SELECT * FROM t",
        "SELECT count(*) FROM orders",
        "EXPLAIN SELECT * FROM t",
    ])
    def test_allowed(self, sql: str) -> None:
        _conn().enforce_read_only(sql)
