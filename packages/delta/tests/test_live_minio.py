"""Live: Delta tables written by delta-rs into a MinIO bucket.

Env-gated (``DATALIC_INTEGRATION=1`` + MinIO from
``../objectstore/tests/docker-compose.yml``, service ``minio``). Tables
are discovered under ``s3://lake/delta/`` by listing ``_delta_log`` keys.
"""

from __future__ import annotations

import os
import socket

import pytest
from datalic_db_core.read_guard import ReadOnlyQueryError

from datalic_delta import DeltaConnector
from datalic_delta.connector import deltalake_storage_options
from tests.retail_delta import seed_retail

MINIO = os.environ.get("DATALIC_MINIO_ENDPOINT", "http://127.0.0.1:19000")
USER = os.environ.get("DATALIC_MINIO_USER", "datalicadmin")
PASSWORD = os.environ.get("DATALIC_MINIO_PASSWORD", "datalicadmin-secret")
STORAGE = {"endpoint": MINIO, "access_key_id": USER, "secret_access_key": PASSWORD,
           "region": "us-east-1"}


def _up() -> bool:
    host, port = MINIO.split("://", 1)[1].split(":")
    try:
        with socket.create_connection((host, int(port)), timeout=1):
            return True
    except OSError:
        return False


pytestmark = pytest.mark.skipif(
    os.environ.get("DATALIC_INTEGRATION") != "1" or not _up(),
    reason="set DATALIC_INTEGRATION=1 and start MinIO",
)


@pytest.fixture(scope="module")
def seeded():
    import boto3

    s3 = boto3.client("s3", endpoint_url=MINIO, aws_access_key_id=USER,
                      aws_secret_access_key=PASSWORD, region_name="us-east-1")
    for b in ("lake", "other-bucket"):
        try:
            s3.create_bucket(Bucket=b)
        except s3.exceptions.BucketAlreadyOwnedByYou:
            pass
    s3.put_object(Bucket="lake", Key="finance/payroll.csv", Body=b"who,amt\nana,1\n")
    return seed_retail("s3://lake/delta", deltalake_storage_options("s3://lake/x", STORAGE))


@pytest.fixture()
async def conn(seeded):
    c = DeltaConnector({"root": "s3://lake/delta/", "storage": STORAGE})
    await c.connect()
    yield c
    await c.disconnect()


async def test_live_discovery_and_query(conn):
    assert {t["name"] for t in await conn.list_tables()} == {"orders", "products"}
    res = await conn.execute(
        "SELECT p.category, sum(o.amount) AS revenue FROM orders o "
        "JOIN products p USING (product_id) GROUP BY 1 ORDER BY revenue DESC LIMIT 1"
    )
    assert res.rows[0]["category"] == "tents"
    assert (await conn.get_table_stats("orders")).row_count == 6


async def test_live_versions(conn):
    assert [v["version"] for v in await conn.list_versions("orders")][:2] == [1, 0]
    assert (await conn.read_version("orders", 0)).row_count == 3


@pytest.mark.parametrize("sql", [
    "SELECT * FROM read_csv_auto('s3://lake/finance/payroll.csv')",
    "SELECT * FROM delta_scan('s3://other-bucket/t')",
    "SELECT * FROM delta_scan('s3://lake/delta/orders/../../finance')",
])
async def test_live_escapes_refused(conn, sql):
    with pytest.raises((ReadOnlyQueryError, PermissionError)):
        await conn.execute(sql)


async def test_live_runtime_sandbox(conn):
    with pytest.raises(Exception, match="(?i)permission|disabled"):
        await conn._run(lambda cur: cur.execute(
            "SELECT * FROM read_csv_auto('s3://lake/finance/payroll.csv')").fetchall())
