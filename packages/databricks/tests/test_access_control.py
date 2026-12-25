"""DBX-1 — Databricks enforce_read_only tests."""

from __future__ import annotations

import pytest
from datalic_db_core.read_only import ReadOnlyViolationError

from datalic_databricks import DatabricksConnector


def _conn():
    return DatabricksConnector({
        "host": "https://x.cloud.databricks.com",
        "http_path": "/sql/1.0/warehouses/abc",
        "access_token": "tok",
    })


class TestAnsi:
    @pytest.mark.parametrize("sql", [
        "INSERT INTO t VALUES (1)",
        "DELETE FROM t",
        "UPDATE t SET x=1",
        "DROP TABLE foo",
        "TRUNCATE TABLE foo",
        "ALTER TABLE t ADD COLUMN c INT",
        "CREATE TABLE t (id INT)",
    ])
    def test_blocked(self, sql: str) -> None:
        with pytest.raises(ReadOnlyViolationError):
            _conn().enforce_read_only(sql)


class TestDatabricksSpecific:
    @pytest.mark.parametrize("sql", [
        "MERGE INTO target USING source ON ...",
        "INSERT OVERWRITE TABLE t SELECT 1",
        "OPTIMIZE t",
        "OPTIMIZE t ZORDER BY (col)",
        "VACUUM t",
        "ANALYZE TABLE t COMPUTE STATISTICS",
        "COPY INTO t FROM '/path/data.csv'",
        "CREATE OR REPLACE TABLE t (id INT)",
        "CREATE VOLUME my_volume",
        "DROP VOLUME my_volume",
        "GRANT SELECT ON t TO `user@example.com`",
        "REVOKE INSERT ON t FROM `user@example.com`",
        "CREATE USER `user@example.com`",
        "CREATE GROUP analysts",
        "RUN JOB 12345",
    ])
    def test_blocked(self, sql: str) -> None:
        with pytest.raises(ReadOnlyViolationError):
            _conn().enforce_read_only(sql)


class TestAllowed:
    @pytest.mark.parametrize("sql", [
        "SELECT * FROM t",
        "SELECT count(*) FROM events",
        "SHOW TABLES",
        "DESCRIBE EXTENDED t",
    ])
    def test_allowed(self, sql: str) -> None:
        _conn().enforce_read_only(sql)


class TestScriptTransform:
    """``SELECT TRANSFORM(...) USING '<program>'`` runs a shell program per row
    on the cluster; it parsed as a plain SELECT and passed the guard."""

    @pytest.mark.parametrize("sql", [
        "SELECT TRANSFORM(a) USING 'cat' AS (x) FROM t",
        "SELECT * FROM (SELECT TRANSFORM(a, b) USING '/bin/sh -c id' AS (x, y) FROM t) s",
    ])
    def test_blocked(self, sql: str) -> None:
        with pytest.raises(ReadOnlyViolationError):
            _conn().enforce_read_only(sql)

    def test_higher_order_transform_function_allowed(self) -> None:
        _conn().enforce_read_only("SELECT transform(arr, x -> x + 1) FROM t")
