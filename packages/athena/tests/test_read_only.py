"""Read-only guard: destructive SQL is refused before StartQueryExecution.

The guard is the shared SQL-family keyword check
(``is_destructive_sql``) plus the Athena-specific surfaces (UNLOAD, CTAS,
MSCK REPAIR, VACUUM, OPTIMIZE). A refused query must never reach the AWS
API — these tests give the connector no client at all, so any attempted
submission would crash differently than the expected refusal.
"""

import pytest

from datalic_db_core.read_only import ReadOnlyViolationError

from datalic_athena import AthenaConnector


def _connector() -> AthenaConnector:
    return AthenaConnector({"database": "sales"})


@pytest.mark.parametrize("sql", [
    "INSERT INTO orders VALUES (1, 'a')",
    "insert into orders select * from staging",
    "DELETE FROM orders WHERE id = 1",
    "DROP TABLE orders",
    "UPDATE orders SET total = 0",
    "CREATE TABLE copy AS SELECT * FROM orders",  # CTAS
    "CREATE TABLE t (id int)",
    "UNLOAD (SELECT * FROM orders) TO 's3://bucket/out/'",
    "MERGE INTO orders USING updates ON orders.id = updates.id",
    "MSCK REPAIR TABLE orders",
    "VACUUM orders",
    "OPTIMIZE orders REWRITE DATA USING BIN_PACK",
    "SELECT 1; DROP TABLE orders",  # second statement is the write
])
def test_destructive_sql_is_refused(sql):
    with pytest.raises(ReadOnlyViolationError):
        _connector().enforce_read_only(sql)


@pytest.mark.parametrize("sql", [
    "SELECT * FROM orders LIMIT 10",
    "SELECT count(*) FROM orders WHERE region = 'emea'",
    "WITH t AS (SELECT id FROM orders) SELECT * FROM t",
    "SHOW TABLES",
    "DESCRIBE orders",
    "EXPLAIN SELECT * FROM orders",
    # Keywords inside string literals are data, not commands.
    "SELECT 'please INSERT nothing' FROM orders",
    "SELECT note FROM orders WHERE note = 'UNLOAD day'",
])
def test_read_only_sql_passes(sql):
    _connector().enforce_read_only(sql)  # must not raise


@pytest.mark.asyncio
async def test_execute_refuses_before_any_api_call():
    """The refusal happens pre-submission: no client exists on this
    connector, so reaching the AWS API would fail with AttributeError —
    the typed refusal proves the guard ran first."""
    c = _connector()
    with pytest.raises(ReadOnlyViolationError):
        await c.execute("UNLOAD (SELECT 1) TO 's3://bucket/x/'")
