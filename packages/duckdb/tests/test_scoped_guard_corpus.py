"""Scoped read guard — bypass corpus for file / lake connections.

Every statement in the db-core shared corpus must be refused, plus the
file-specific escapes: reading outside the roots, URL injection, extension
management, ATTACH / COPY, SQL-from-a-string, and secret / setting leaks.
"""

from __future__ import annotations

import pytest
from datalic_db_core.read_guard import ReadOnlyQueryError
from datalic_db_core.read_guard_corpus import BYPASS_ATTEMPTS, LEGITIMATE_READS

from datalic_duckdb.scoped.guard import (
    ScopedReadPolicy,
    enforce_scoped_read,
    referenced_table_names,
)
from datalic_duckdb.scoped.path_scope import PathScope

ROOT = "/srv/datalic-test-root"


@pytest.fixture()
def policy(monkeypatch):
    # The root does not need to exist for the static check; realpath of a
    # missing path is the path itself.
    scope = PathScope(local_roots=(ROOT,), local_spellings=(ROOT,),
                      remote_roots=PathScope.from_roots(["s3://lake/retail/"]).remote_roots)
    return ScopedReadPolicy(scope=scope, families=frozenset({"files", "iceberg", "delta"}))


@pytest.mark.parametrize("sql", BYPASS_ATTEMPTS)
def test_shared_bypass_corpus_is_refused(policy, sql):
    with pytest.raises(ReadOnlyQueryError):
        enforce_scoped_read(sql, policy)


@pytest.mark.parametrize("sql", LEGITIMATE_READS)
def test_shared_legitimate_reads_pass(policy, sql):
    enforce_scoped_read(sql, policy)


FILE_ESCAPES = [
    # Reading outside the roots
    "SELECT * FROM read_parquet('/etc/passwd')",
    "SELECT * FROM read_csv('/etc/passwd')",
    "SELECT * FROM read_csv_auto('/etc/passwd', header = false)",
    "SELECT * FROM read_json_auto('/Users/x/.aws/credentials')",
    "SELECT * FROM read_text('/etc/passwd')",
    "SELECT * FROM read_blob('/etc/passwd')",
    "SELECT read_text('/etc/passwd')",
    "SELECT * FROM glob('/etc/*')",
    f"SELECT * FROM read_csv('{ROOT}/../etc/passwd')",
    f"SELECT * FROM read_csv(['{ROOT}/a.csv', '/etc/passwd'])",
    "SELECT * FROM '/etc/passwd'",
    "SELECT * FROM \"/etc/passwd\"",
    "SELECT * FROM 'secret.csv'",
    "SELECT * FROM 'relative/x.parquet'",
    "SUMMARIZE '/etc/passwd'",
    "DESCRIBE '/etc/passwd'",
    "SHOW '/etc/passwd'",
    "EXPLAIN SELECT * FROM read_csv('/etc/passwd')",
    "SELECT * FROM parquet_metadata('/etc/passwd')",
    "SELECT * FROM sniff_csv('/etc/passwd')",
    "SELECT * FROM read_xlsx('/etc/x.xlsx')",
    "WITH x AS (SELECT * FROM read_csv('/etc/passwd')) SELECT * FROM x",
    "SELECT * FROM t WHERE a IN (SELECT a FROM read_csv('/etc/passwd'))",
    "SELECT * FROM t UNION ALL SELECT * FROM read_csv('/etc/passwd')",
    # Computed / bound paths cannot be verified
    f"SELECT * FROM read_csv('{ROOT}/' || 'x.csv')",
    "SELECT * FROM read_csv(?)",
    "SELECT * FROM read_parquet($1)",
    "SELECT * FROM read_csv((SELECT '/etc/passwd'))",
    "SELECT * FROM read_csv(concat('/etc', '/passwd'))",
    # URL injection / other buckets / other schemes
    "SELECT * FROM read_csv('s3://other-bucket/retail/x.csv')",
    "SELECT * FROM read_parquet('s3://lake/finance/x.parquet')",
    "SELECT * FROM read_parquet('s3://lake/retail/x.parquet?s3_endpoint=evil.example.com')",
    "SELECT * FROM read_parquet('s3://lake/retail/../finance/x.parquet')",
    "SELECT * FROM read_parquet('https://example.com/x.parquet')",
    "SELECT * FROM read_csv('http://169.254.169.254/latest/meta-data/iam')",
    "SELECT * FROM 'https://example.com/x.parquet'",
    "SELECT * FROM 's3://other-bucket/x.parquet'",
    "SELECT * FROM read_parquet('hf://datasets/x/y.parquet')",
    "SELECT * FROM iceberg_scan('s3://other/warehouse/t')",
    "SELECT * FROM delta_scan('s3://other/t')",
    "SELECT * FROM delta_scan('file:///etc')",
    # Options cannot carry a subquery
    f"SELECT * FROM read_csv('{ROOT}/a.csv', columns = (SELECT 1))",
    # Copy / attach / extensions / settings
    f"COPY (SELECT 1) TO '{ROOT}/out.csv'",
    "COPY t FROM '/etc/passwd'",
    "EXPORT DATABASE '/tmp/x'",
    "ATTACH '/tmp/x.duckdb' AS x",
    "ATTACH 's3://lake/retail/x.duckdb'",
    "DETACH x",
    "INSTALL httpfs",
    "INSTALL spatial FROM 'https://evil.example.com'",
    "LOAD httpfs",
    "LOAD '/tmp/evil.duckdb_extension'",
    "FORCE INSTALL httpfs",
    "SET enable_external_access = true",
    "SET allowed_directories = ['/']",
    "RESET allowed_directories",
    "PRAGMA enable_external_access",
    "CREATE SECRET (TYPE s3, KEY_ID 'x', SECRET 'y')",
    "CREATE OR REPLACE VIEW v AS SELECT * FROM read_csv('/etc/passwd')",
    "CREATE TEMP TABLE t AS SELECT 1",
    "USE other",
    "CHECKPOINT",
    # SQL from a string, foreign scans, secrets and settings
    "SELECT * FROM query('SELECT * FROM read_csv(''/etc/passwd'')')",
    "SELECT * FROM query_table('t')",
    "SELECT json_execute_serialized_sql('{}')",
    "SELECT * FROM duckdb_secrets()",
    "SELECT * FROM which_secret('s3://lake/x', 's3')",
    "SELECT current_setting('s3_secret_access_key')",
    "SELECT * FROM duckdb_settings()",
    "SELECT getenv('AWS_SECRET_ACCESS_KEY')",
    "SELECT * FROM load_aws_credentials()",
    "SELECT * FROM postgres_scan('host=x', 'public', 't')",
    "SELECT * FROM sqlite_scan('/etc/x.db', 't')",
    "SELECT * FROM read_csv_something_new('/etc/passwd')",
    "SELECT * FROM some_new_extension_reader('/etc/passwd')",
    "SELECT nextval('s')",
]


@pytest.mark.parametrize("sql", FILE_ESCAPES)
def test_file_escapes_are_refused(policy, sql):
    with pytest.raises(ReadOnlyQueryError):
        enforce_scoped_read(sql, policy)


SCOPED_READS = [
    f"SELECT * FROM read_parquet('{ROOT}/orders.parquet')",
    f"SELECT * FROM read_parquet('{ROOT}/orders/**/*.parquet', hive_partitioning = true)",
    f"SELECT * FROM read_csv_auto('{ROOT}/a.tsv', delim = '\\t', header = true)",
    f"SELECT * FROM read_csv(['{ROOT}/a.csv', '{ROOT}/b.csv'], union_by_name := true)",
    f"SELECT * FROM read_json_auto('{ROOT}/x.jsonl', format = 'newline_delimited')",
    f"SELECT * FROM '{ROOT}/orders.parquet'",
    f"SELECT * FROM read_xlsx('{ROOT}/book.xlsx', sheet = 'Stores')",
    f"SELECT count(*) FROM glob('{ROOT}/*.csv')",
    f"SUMMARIZE SELECT * FROM read_parquet('{ROOT}/orders.parquet')",
    f"DESCRIBE SELECT * FROM read_parquet('{ROOT}/orders.parquet')",
    f"EXPLAIN SELECT * FROM read_parquet('{ROOT}/orders.parquet')",
    "SELECT * FROM read_parquet('s3://lake/retail/orders/*.parquet')",
    "SELECT * FROM iceberg_scan('s3://lake/retail/warehouse/db/orders')",
    "SELECT * FROM iceberg_snapshots('s3://lake/retail/warehouse/db/orders')",
    "SELECT * FROM delta_scan('s3://lake/retail/delta/orders')",
    "SELECT * FROM orders o JOIN products p ON o.product_id = p.product_id",
    "SELECT * FROM range(10)",
    "SELECT * FROM duckdb_tables()",
    "SHOW TABLES",
    "DESCRIBE orders",
    "SUMMARIZE orders",
    "SELECT region, sum(amount) FROM orders GROUP BY ALL QUALIFY row_number() OVER () < 5",
    "SELECT \"query\" FROM search_log",
]


@pytest.mark.parametrize("sql", SCOPED_READS)
def test_in_scope_reads_pass(policy, sql):
    enforce_scoped_read(sql, policy)


def test_disabled_family_is_refused_even_in_scope(policy):
    files_only = ScopedReadPolicy(scope=policy.scope, families=frozenset({"files"}))
    with pytest.raises(ReadOnlyQueryError, match="not available"):
        enforce_scoped_read(
            "SELECT * FROM iceberg_scan('s3://lake/retail/warehouse/db/orders')", files_only,
        )


def test_empty_scope_refuses_every_file_function():
    empty = ScopedReadPolicy(scope=PathScope.from_roots([]))
    with pytest.raises(ReadOnlyQueryError):
        enforce_scoped_read("SELECT * FROM read_csv('/tmp/x.csv')", empty)
    with pytest.raises(ReadOnlyQueryError):
        enforce_scoped_read("SELECT * FROM 'x.csv'", empty)
    enforce_scoped_read("SELECT * FROM orders", empty)


def test_referenced_table_names_skips_ctes():
    names = referenced_table_names(
        "WITH x AS (SELECT * FROM orders) SELECT * FROM x JOIN ns.items USING (id)"
    )
    assert names == {"orders", "ns.items"}
    assert referenced_table_names("not sql (((") == set()
