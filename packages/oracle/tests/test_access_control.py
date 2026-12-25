"""ORACLE-1 — Oracle enforce_read_only tests."""

from __future__ import annotations

import pytest
from datalic_db_core.read_only import ReadOnlyViolationError

from datalic_oracle import OracleConnector


def _conn():
    return OracleConnector({"user": "u", "password": "p", "dsn": "host/SID"})


class TestAnsi:
    @pytest.mark.parametrize("sql", [
        "INSERT INTO t VALUES (1)",
        "DELETE FROM users",
        "UPDATE t SET x=1",
        "DROP TABLE foo",
        "TRUNCATE TABLE foo",
        "ALTER TABLE t ADD c NUMBER",
        "CREATE TABLE t (id NUMBER)",
    ])
    def test_blocked(self, sql: str) -> None:
        with pytest.raises(ReadOnlyViolationError):
            _conn().enforce_read_only(sql)


class TestOracleSpecific:
    @pytest.mark.parametrize("sql", [
        "BEGIN UPDATE t SET x = 1; END;",
        "DECLARE n NUMBER; BEGIN n := 1; END;",
        "EXEC my_proc",
        "EXEC my_proc(1, 2)",
        "EXECUTE my_proc",
        "MERGE INTO target USING source ON ...",
        "COMMIT",
        "ROLLBACK",
        "SAVEPOINT sp1",
        "GRANT SELECT ON t TO u",
        "REVOKE INSERT ON t FROM u",
        "CREATE USER u IDENTIFIED BY p",
        "CREATE ROLE r",
        "CREATE DATABASE LINK dl CONNECT TO u IDENTIFIED BY p USING 'host'",
        "DROP USER u",
        "DROP DATABASE LINK dl",
        "BEGIN DBMS_SCHEDULER.CREATE_JOB('j'); END;",
        "BEGIN DBMS_FILE_TRANSFER.PUT_FILE('a','b','c','d'); END;",
    ])
    def test_blocked(self, sql: str) -> None:
        with pytest.raises(ReadOnlyViolationError):
            _conn().enforce_read_only(sql)


class TestDblinkLogged:
    def test_dblink_logged(self, caplog: pytest.LogCaptureFixture) -> None:
        import logging
        c = _conn()
        with caplog.at_level(logging.WARNING, logger="datalic_oracle.connector"):
            c.enforce_read_only("SELECT * FROM remote_table@my_dblink")
        assert any("Oracle database link" in r.getMessage() for r in caplog.records)


class TestAllowed:
    @pytest.mark.parametrize("sql", [
        "SELECT * FROM t",
        "SELECT count(*) FROM orders",
        "SELECT user FROM dual",
    ])
    def test_allowed(self, sql: str) -> None:
        _conn().enforce_read_only(sql)
