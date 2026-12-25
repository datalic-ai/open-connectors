"""TRINO-1 — Trino enforce_read_only tests."""

from __future__ import annotations

import pytest
from datalic_db_core.read_only import ReadOnlyViolationError

from datalic_trino import TrinoConnector


def _conn():
    return TrinoConnector({"host": "h", "user": "u", "catalog": "hive", "schema": "default"})


class TestAnsi:
    @pytest.mark.parametrize("sql", [
        "INSERT INTO t VALUES (1)",
        "DELETE FROM t",
        "UPDATE t SET x=1",
        "DROP TABLE foo",
        "CREATE TABLE t (id INT)",
        "ALTER TABLE t ADD COLUMN c INT",
    ])
    def test_blocked(self, sql: str) -> None:
        with pytest.raises(ReadOnlyViolationError):
            _conn().enforce_read_only(sql)


class TestTrinoSpecific:
    @pytest.mark.parametrize("sql", [
        "MERGE INTO t USING s ON ...",
        "CREATE TABLE my_tbl AS SELECT 1",
        "CALL system.runtime.kill_query(query_id => 'x')",
        "GRANT SELECT ON t TO user",
        "REVOKE INSERT ON t FROM user",
        "CREATE ROLE analyst",
        "DROP ROLE analyst",
    ])
    def test_blocked(self, sql: str) -> None:
        with pytest.raises(ReadOnlyViolationError):
            _conn().enforce_read_only(sql)


class TestAllowed:
    @pytest.mark.parametrize("sql", [
        "SELECT * FROM t",
        "SELECT count(*) FROM events",
        "SHOW TABLES FROM hive.default",
        "DESCRIBE t",
        # Multi-catalog query — federation is by design; allowed (logged elsewhere)
        "SELECT a.x FROM hive.default.a a JOIN postgres.public.b b ON a.id = b.id",
    ])
    def test_allowed(self, sql: str) -> None:
        _conn().enforce_read_only(sql)
