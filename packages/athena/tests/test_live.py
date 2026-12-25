"""Live end-to-end test against a real AWS Athena workgroup.

Skipped unless the environment provides:

- ``ATHENA_TEST_WORKGROUP``       — workgroup to run in (e.g. ``primary``)
- ``ATHENA_TEST_DATABASE``        — Glue database to pin
- ``ATHENA_TEST_OUTPUT_LOCATION`` — S3 staging URI (``s3://bucket/prefix/``)
- ambient AWS credentials (env vars, ~/.aws, or an instance role) with
  Athena + Glue + S3 permissions, and ``ATHENA_TEST_REGION`` (or a default
  region in the ambient config chain via ``AWS_DEFAULT_REGION``).

Each run submits real (billed) Athena queries — tiny ones, but real.
"""

from __future__ import annotations

import os

import pytest
import pytest_asyncio

from datalic_athena import AthenaConnector

_REQUIRED = (
    "ATHENA_TEST_WORKGROUP",
    "ATHENA_TEST_DATABASE",
    "ATHENA_TEST_OUTPUT_LOCATION",
)

pytestmark = pytest.mark.skipif(
    not all(os.environ.get(v) for v in _REQUIRED),
    reason=f"live Athena env not configured (need {', '.join(_REQUIRED)})",
)


@pytest_asyncio.fixture
async def connector():
    config = {
        "workgroup": os.environ["ATHENA_TEST_WORKGROUP"],
        "database": os.environ["ATHENA_TEST_DATABASE"],
        "output_location": os.environ["ATHENA_TEST_OUTPUT_LOCATION"],
    }
    region = os.environ.get("ATHENA_TEST_REGION") or os.environ.get("AWS_DEFAULT_REGION")
    if region:
        config["region"] = region
    c = AthenaConnector(config)
    await c.connect()
    yield c
    await c.disconnect()


@pytest.mark.asyncio
async def test_select_end_to_end(connector):
    """Regression: the previous athena key spoke the Trino wire protocol and
    could never reach real Athena. This proves the rebuilt connector runs a
    real SELECT through StartQueryExecution → poll → GetQueryResults.
    Fixed by commit b6129f6."""
    resp = await connector.execute("SELECT 1 AS one, 'ok' AS label")
    assert resp.database_type == "athena"
    assert resp.rows == [{"one": 1, "label": "ok"}]
    assert resp.truncated is False


@pytest.mark.asyncio
async def test_connection_and_version(connector):
    assert await connector.test_connection() is True
    version = await connector.get_version()
    assert "Athena" in version


@pytest.mark.asyncio
async def test_list_tables_and_stats(connector):
    tables = await connector.list_tables()
    assert isinstance(tables, list)
    stats = await connector.get_database_stats()
    assert stats.database_type == "athena"
    assert stats.table_count == len(tables)


@pytest.mark.asyncio
async def test_max_rows_and_truncation(connector):
    resp = await connector.execute(
        "SELECT * FROM (VALUES 1, 2, 3, 4, 5) AS t(n)", max_rows=2
    )
    assert resp.row_count == 2
    assert resp.truncated is True


@pytest.mark.asyncio
async def test_destructive_sql_refused_live(connector):
    from datalic_db_core.read_only import ReadOnlyViolationError

    with pytest.raises(ReadOnlyViolationError):
        await connector.execute("CREATE TABLE should_never_exist AS SELECT 1")
