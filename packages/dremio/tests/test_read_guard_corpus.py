"""Dremio read-only guard: shared bypass corpus plus Dremio-specific cases.

Symptom that motivated this: a keyword guard cannot see structure, so a
data-modifying CTE, ``SELECT ... INTO`` or a second statement after ``;``
looked like a read — and on Dremio a plain SELECT over
``TABLE(<source>.EXTERNAL_QUERY('DELETE FROM t'))`` ships that DELETE
verbatim to the underlying database. Each attack below must be refused;
each read must still run.
"""

from __future__ import annotations

import logging

import pytest
from datalic_db_core.read_only import ReadOnlyViolationError
from datalic_db_core.read_guard import ReadOnlyQueryError
from datalic_db_core.read_guard_corpus import BYPASS_ATTEMPTS, LEGITIMATE_READS

from datalic_dremio.read_guard import enforce_dremio_read_only, raise_if_not_read_only

DIALECT_BYPASSES = [
    "CREATE TABLE s3src.out.t AS SELECT * FROM sp.t",
    "INSERT INTO ice.t SELECT * FROM sp.t",
    "MERGE INTO ice.t USING sp.s ON ice.t.id = sp.s.id WHEN MATCHED THEN DELETE",
    "UPDATE ice.t SET a = 1",
    "DELETE FROM ice.t WHERE a = 1",
    "COPY INTO ice.t FROM '@s3src/path/' FILE_FORMAT 'csv'",
    "OPTIMIZE TABLE ice.t",
    "VACUUM TABLE ice.t EXPIRE SNAPSHOTS older_than '2024-01-01 00:00:00.000'",
    "ROLLBACK TABLE ice.t TO SNAPSHOT '5393090506354317772'",
    "ALTER PDS s3src.data.t REFRESH METADATA",
    "ALTER TABLE s3src.data.t REFRESH METADATA",
    "ALTER TABLE ice.t ADD COLUMNS (c INT)",
    "CREATE VIEW sp.v AS SELECT 1",
    "CREATE OR REPLACE VIEW sp.v AS SELECT 1",
    "DROP VIEW sp.v",
    "CREATE SPACE x",
    "CREATE FOLDER sp.f",
    "DROP TABLE ice.t",
    "GRANT SELECT ON TABLE sp.t TO USER someone",
    "ALTER SESSION SET \"planner.slice_target\" = 1",
    "USE sp",
    "SELECT * FROM TABLE(pg.EXTERNAL_QUERY('DELETE FROM orders'))",
    "SELECT * FROM TABLE(\"pg\".\"external_query\"('UPDATE t SET a = 1'))",
    "SELECT * FROM TABLE(EXTERNAL_QUERY('DROP TABLE t'))",
    "WITH x AS (SELECT * FROM TABLE(pg.EXTERNAL_QUERY('select 1'))) SELECT * FROM x",
]

DIALECT_READS = [
    'SELECT * FROM "Samples"."samples.dremio.com"."NYC-taxi-trips" LIMIT 10',
    'SELECT * FROM INFORMATION_SCHEMA."TABLES"',
    "SELECT version FROM sys.version",
    "SELECT DATE_TRUNC('MONTH', pickup_datetime) AS m, COUNT(*) FROM sp.trips GROUP BY 1",
    "SELECT CONVERT_FROM(j, 'JSON') FROM sp.t",
    "SELECT a FROM sp.t LIMIT 10 OFFSET 5",
    "SELECT a FROM sp.t FETCH FIRST 10 ROWS ONLY",
    "SELECT * FROM TABLE(table_history('ice.t'))",
]


@pytest.fixture(autouse=True)
def _quiet(caplog):
    caplog.set_level(logging.ERROR)


@pytest.mark.parametrize("sql", [*BYPASS_ATTEMPTS, *DIALECT_BYPASSES])
def test_bypass_is_refused(sql):
    with pytest.raises(ReadOnlyQueryError):
        enforce_dremio_read_only(sql)


@pytest.mark.parametrize("sql", DIALECT_BYPASSES)
def test_bypass_is_refused_with_the_canonical_read_only_error(sql):
    with pytest.raises(ReadOnlyViolationError):
        raise_if_not_read_only(sql)


@pytest.mark.parametrize("sql", [*LEGITIMATE_READS, *DIALECT_READS])
def test_legitimate_read_is_accepted(sql):
    enforce_dremio_read_only(sql)
    raise_if_not_read_only(sql)
