"""MSSQL-1 — SQL Server enforce_read_only tests."""

from __future__ import annotations

import pytest
from datalic_db_core.read_only import ReadOnlyViolationError

from datalic_sqlserver import SQLServerConnector


def _conn():
    return SQLServerConnector({"host": "h", "user": "u", "password": "p", "database": "db"})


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


class TestSqlServerSpecific:
    @pytest.mark.parametrize("sql", [
        "BULK INSERT t FROM 'data.csv'",
        "WAITFOR DELAY '00:01:00'",  # DoS surface
        "EXEC xp_cmdshell 'whoami'",
        "EXEC sp_who",
        "EXEC my_proc",
        "EXECUTE my_proc 1, 2",
        "MERGE INTO target USING source ON ...",
        "SELECT * INTO new_table FROM old_table",
        "GRANT SELECT ON t TO u",
        "REVOKE INSERT ON t FROM u",
        "DENY UPDATE ON t TO u",
        "CREATE LOGIN myuser WITH PASSWORD='x'",
        "CREATE USER myuser FROM LOGIN myuser",
        "CREATE ROLE my_role",
        "DROP LOGIN myuser",
    ])
    def test_blocked(self, sql: str) -> None:
        with pytest.raises(ReadOnlyViolationError):
            _conn().enforce_read_only(sql)


class TestLinkedServer:
    @pytest.mark.parametrize("sql", [
        "SELECT * FROM OPENQUERY(linked, 'SELECT * FROM t')",
        "SELECT * FROM OPENROWSET('SQLNCLI', 'Server=x;', 'SELECT 1')",
    ])
    def test_pass_through_queries_are_refused(self, sql: str) -> None:
        """OPENQUERY / OPENROWSET send an arbitrary string to another
        server, where it can be a write — the read-only promise cannot be
        checked across that hop, so they are refused (they used to be
        logged and let through)."""
        with pytest.raises(ReadOnlyViolationError):
            _conn().enforce_read_only(sql)


class TestAllowed:
    @pytest.mark.parametrize("sql", [
        "SELECT * FROM t",
        "SELECT count(*) FROM orders",
        "SELECT TOP 10 * FROM users",
    ])
    def test_allowed(self, sql: str) -> None:
        _conn().enforce_read_only(sql)
