"""Snowflake enforce_read_only tests.

Pins the Snowflake-specific destructive surface.
"""

from __future__ import annotations

import pytest
from datalic_db_core.read_only import ReadOnlyViolationError

from datalic_snowflake import SnowflakeConnector


def _conn():
    return SnowflakeConnector({
        "account": "test", "user": "u", "password": "p",
        "database": "TESTDB", "warehouse": "WH",
    })


class TestEnforceReadOnlyAnsi:
    @pytest.mark.parametrize(
        "sql",
        [
            "INSERT INTO t VALUES (1)",
            "DELETE FROM users",
            "UPDATE t SET x=1",
            "DROP TABLE foo",
            "TRUNCATE TABLE foo",
            "ALTER TABLE t ADD COLUMN c INT",
            "CREATE TABLE t (id INT)",
            "GRANT SELECT ON t TO u",
            "MERGE INTO t USING s ON ...",
        ],
    )
    def test_ansi_blocked(self, sql: str) -> None:
        with pytest.raises(ReadOnlyViolationError):
            _conn().enforce_read_only(sql)


class TestEnforceReadOnlySnowflakeSpecific:
    @pytest.mark.parametrize(
        "sql",
        [
            "MERGE INTO target USING source ON ...",
            "COPY INTO mytable FROM @stage",
            "PUT file:///local.csv @stage",
            "REMOVE @stage/file.csv",
            "UNDROP TABLE archived",
            "CREATE STAGE my_stage",
            "CREATE OR REPLACE STAGE my_stage URL='s3://...'",
            "ALTER STAGE my_stage SET URL='s3://...'",
            "DROP STAGE my_stage",
            "CREATE WAREHOUSE compute_wh",
            "ALTER WAREHOUSE compute_wh SET WAREHOUSE_SIZE='X-LARGE'",
            "DROP WAREHOUSE compute_wh",
            "SUSPEND WAREHOUSE compute_wh",
            "RESUME WAREHOUSE compute_wh",
            "CREATE STREAM st ON TABLE t",
            "CREATE TASK t WAREHOUSE=wh AS SELECT 1",
            "CREATE PIPE p AS COPY INTO t FROM @stage",
            "CREATE ROLE analyst",
            "CALL my_proc()",
            "CALL my_schema.my_proc(1, 2)",
        ],
    )
    def test_snowflake_blocked(self, sql: str) -> None:
        with pytest.raises(ReadOnlyViolationError):
            _conn().enforce_read_only(sql)


class TestEnforceReadOnlyAllowed:
    @pytest.mark.parametrize(
        "sql",
        [
            "SELECT * FROM t",
            "SELECT count(*) FROM orders",
            "SHOW TABLES IN SCHEMA public",
            "DESCRIBE TABLE t",
            "EXPLAIN SELECT * FROM t",
            "SELECT 'don''t MERGE' AS warning",
        ],
    )
    def test_allowed(self, sql: str) -> None:
        _conn().enforce_read_only(sql)  # must not raise
