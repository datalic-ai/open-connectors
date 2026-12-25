"""Hive / Spark SQL read-only guard: shared bypass corpus plus family cases.

Symptom that motivated this: a keyword guard cannot see structure, and on
the HiveServer2 family several escapes are spelled as a plain SELECT —
``SELECT TRANSFORM(col) USING '<shell>'`` runs a program on the cluster,
``reflect()`` / ``java_method()`` call any Java static method, and
``parquet.`/path``` reads a file directly past table authorization. Each
attack below must be refused in both dialects; each read must still run.
"""

from __future__ import annotations

import logging

import pytest
from datalic_db_core.read_only import ReadOnlyViolationError
from datalic_db_core.read_guard import ReadOnlyQueryError
from datalic_db_core.read_guard_corpus import BYPASS_ATTEMPTS, LEGITIMATE_READS

from datalic_hive.read_guard import enforce_hive_read_only, raise_if_not_read_only

DIALECTS = ["hive", "spark"]

FAMILY_BYPASSES = [
    "INSERT OVERWRITE TABLE t SELECT * FROM s",
    "INSERT INTO TABLE t PARTITION (dt='2024-01-01') SELECT * FROM s",
    "INSERT OVERWRITE DIRECTORY '/tmp/out' SELECT * FROM t",
    "INSERT OVERWRITE LOCAL DIRECTORY '/tmp/out' SELECT * FROM t",
    "LOAD DATA INPATH '/data/x' INTO TABLE t",
    "LOAD DATA LOCAL INPATH '/etc/passwd' OVERWRITE INTO TABLE t",
    "ADD JAR hdfs:///tmp/evil.jar",
    "ADD FILE /tmp/x.sh",
    "ADD ARCHIVE /tmp/x.tgz",
    "CREATE TEMPORARY FUNCTION f AS 'com.evil.Udf' USING JAR 'hdfs:///evil.jar'",
    "CREATE FUNCTION f AS 'com.evil.Udf'",
    "MSCK REPAIR TABLE t",
    "SET hive.exec.dynamic.partition.mode=nonstrict",
    "SET",
    "RESET",
    "dfs -rm -r /warehouse",
    "!rm -rf /",
    "CACHE TABLE t",
    "UNCACHE TABLE t",
    "REFRESH TABLE t",
    "ANALYZE TABLE t COMPUTE STATISTICS",
    "ALTER TABLE t ADD PARTITION (dt='x')",
    "DROP DATABASE d CASCADE",
    "USE other_db",
    # Spelled as SELECT, refused by the family checks
    "SELECT TRANSFORM(a, b) USING 'sh -c \"curl evil\"' AS (x, y) FROM t",
    "SELECT reflect('java.lang.Runtime', 'getRuntime')",
    "SELECT reflect2(a, 'getBytes') FROM t",
    "SELECT java_method('java.lang.System', 'exit', 0)",
    "SELECT in_file('x', '/etc/passwd')",
    "SELECT * FROM parquet.`/warehouse/secret/`",
    "SELECT * FROM csv.`s3://bucket/keys.csv`",
    "SELECT * FROM `json`.`/etc/hosts`",
    "SELECT * FROM t WHERE id IN (SELECT id FROM orc.`/data/x`)",
    "WITH c AS (SELECT * FROM delta.`/lake/t`) SELECT * FROM c",
    "SELECT * FROM text.`file:///etc/shadow`",
]

FAMILY_READS = [
    "SELECT `id`, `name` FROM `sales`.`orders` LIMIT 10",
    "SELECT a, item FROM t LATERAL VIEW explode(arr) x AS item",
    "SELECT get_json_object(doc, '$.a') FROM t",
    "SELECT to_date(ts), count(*) FROM t GROUP BY to_date(ts)",
    "SELECT * FROM t TABLESAMPLE (10 PERCENT)",
    "SHOW DATABASES",
    "SHOW TABLES IN sales",
    "DESCRIBE sales.orders",
    "DESCRIBE FORMATTED sales.orders",
    "EXPLAIN SELECT * FROM t",
    "SELECT collect_list(a) FROM t GROUP BY b",
    "SELECT * FROM parquet_events",          # a table merely named like a format
    "SELECT * FROM db_parquet.t",
]

SPARK_READS = [
    "SELECT * FROM spark_catalog.default.t",
    "SELECT transform(arr, x -> x + 1) FROM t",   # higher-order fn, not a script
    "SELECT * FROM t LIMIT 10 OFFSET 5",
    "SHOW CATALOGS",
]


@pytest.fixture(autouse=True)
def _quiet(caplog):
    caplog.set_level(logging.ERROR)


@pytest.mark.parametrize("dialect", DIALECTS)
@pytest.mark.parametrize("sql", [*BYPASS_ATTEMPTS, *FAMILY_BYPASSES])
def test_bypass_is_refused(sql, dialect):
    with pytest.raises(ReadOnlyQueryError):
        enforce_hive_read_only(sql, dialect=dialect)


@pytest.mark.parametrize("dialect", DIALECTS)
@pytest.mark.parametrize("sql", FAMILY_BYPASSES)
def test_bypass_is_refused_with_the_canonical_read_only_error(sql, dialect):
    with pytest.raises(ReadOnlyViolationError):
        raise_if_not_read_only(sql, dialect=dialect)


@pytest.mark.parametrize("dialect", DIALECTS)
@pytest.mark.parametrize("sql", [*LEGITIMATE_READS, *FAMILY_READS])
def test_legitimate_read_is_accepted(sql, dialect):
    enforce_hive_read_only(sql, dialect=dialect)
    raise_if_not_read_only(sql, dialect=dialect)


@pytest.mark.parametrize("sql", SPARK_READS)
def test_spark_only_read_is_accepted(sql):
    enforce_hive_read_only(sql, dialect="spark")


def test_unknown_dialect_raises():
    with pytest.raises(ValueError, match="unknown"):
        enforce_hive_read_only("SELECT 1", dialect="presto")
