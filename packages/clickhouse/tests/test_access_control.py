"""ClickHouse enforce_read_only tests."""

from __future__ import annotations

import pytest
from datalic_db_core.read_only import ReadOnlyViolationError

from datalic_clickhouse import ClickHouseConnector


def _conn():
    return ClickHouseConnector({"host": "h", "user": "u", "password": "p", "database": "db"})


class TestAnsi:
    @pytest.mark.parametrize("sql", [
        "INSERT INTO t VALUES (1)",
        "ALTER TABLE t DELETE WHERE id=1",
        "DROP TABLE foo",
        "TRUNCATE TABLE foo",
        "CREATE TABLE t (id Int) ENGINE=Memory",
        "GRANT SELECT ON t TO u",
    ])
    def test_blocked(self, sql: str) -> None:
        with pytest.raises(ReadOnlyViolationError):
            _conn().enforce_read_only(sql)


class TestClickHouseSpecific:
    @pytest.mark.parametrize("sql", [
        "OPTIMIZE TABLE t",
        "OPTIMIZE TABLE t FINAL",
        "SYSTEM RELOAD CONFIG",
        "SYSTEM DROP CACHE",
        "SYSTEM RESTART REPLICA t",
        "ATTACH TABLE t",
        "DETACH TABLE t",
        "ALTER TABLE t REPLACE PARTITION 1 FROM other",
        "CREATE DICTIONARY d (...)",
        "CREATE OR REPLACE DICTIONARY d (...)",
        "ALTER DICTIONARY d UPDATE",
        "DROP DICTIONARY d",
        "CREATE MATERIALIZED VIEW mv AS SELECT * FROM t",
        "DROP MATERIALIZED VIEW mv",
    ])
    def test_blocked(self, sql: str) -> None:
        with pytest.raises(ReadOnlyViolationError):
            _conn().enforce_read_only(sql)


class TestFederationLogged:
    def test_remote_logged(self, caplog: pytest.LogCaptureFixture) -> None:
        import logging
        c = _conn()
        with caplog.at_level(logging.WARNING, logger="datalic_clickhouse.connector"):
            c.enforce_read_only("SELECT * FROM remote('host:9000', db.t)")
        assert any("ClickHouse" in r.getMessage() for r in caplog.records)


class TestAllowed:
    @pytest.mark.parametrize("sql", [
        "SELECT * FROM t",
        "SELECT count(*) FROM events",
        "SHOW TABLES",
        "DESCRIBE TABLE t",
    ])
    def test_allowed(self, sql: str) -> None:
        _conn().enforce_read_only(sql)
