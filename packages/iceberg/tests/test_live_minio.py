"""Live: an Iceberg SQL catalog whose warehouse is a MinIO bucket.

Env-gated (``DATALIC_INTEGRATION=1`` + MinIO from
``../objectstore/tests/docker-compose.yml``, service ``minio``). pyiceberg
writes the tables to ``s3://warehouse/``; the connector reads them through
DuckDB's ``iceberg`` + ``httpfs`` extensions with an S3 secret derived from
the catalog's ``s3.*`` properties.
"""

from __future__ import annotations

import os
import socket

import pytest
from datalic_db_core.read_guard import ReadOnlyQueryError

from datalic_iceberg import IcebergConnector
from tests.retail_lake import seed_retail

MINIO = os.environ.get("DATALIC_MINIO_ENDPOINT", "http://127.0.0.1:19000")
USER = os.environ.get("DATALIC_MINIO_USER", "datalicadmin")
PASSWORD = os.environ.get("DATALIC_MINIO_PASSWORD", "datalicadmin-secret")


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
def catalog_props(tmp_path_factory):
    import boto3
    from pyiceberg.catalog import load_catalog

    s3 = boto3.client("s3", endpoint_url=MINIO, aws_access_key_id=USER,
                      aws_secret_access_key=PASSWORD, region_name="us-east-1")
    for b in ("warehouse", "other-bucket"):
        try:
            s3.create_bucket(Bucket=b)
        except s3.exceptions.BucketAlreadyOwnedByYou:
            pass
    s3.put_object(Bucket="other-bucket", Key="secret.csv", Body=b"token\nhunter2\n")
    db = tmp_path_factory.mktemp("cat") / "catalog.db"
    props = {
        "type": "sql", "uri": f"sqlite:///{db}", "warehouse": "s3://warehouse/",
        "s3.endpoint": MINIO, "s3.access-key-id": USER, "s3.secret-access-key": PASSWORD,
        "s3.region": "us-east-1", "s3.path-style-access": "true",
    }
    seed_retail(load_catalog("live", **props))
    return {"name": "live", **props}


@pytest.fixture()
async def conn(catalog_props):
    c = IcebergConnector({"catalog": catalog_props})
    await c.connect()
    yield c
    await c.disconnect()


async def test_live_catalog_and_query(conn):
    assert {t["name"] for t in await conn.list_tables()} == {"orders", "products"}
    ds = conn._dataset("orders")
    assert ds.meta["metadata_location"].startswith("s3://warehouse/")
    res = await conn.execute(
        "SELECT o.region, count(*) AS n FROM orders o JOIN products p USING (product_id) "
        "GROUP BY 1 ORDER BY 1"
    )
    assert [(r["region"], r["n"]) for r in res.rows] == [("east", 3), ("west", 3)]


async def test_live_time_travel(conn):
    snaps = await conn.list_snapshots("orders")
    assert len(snaps) == 2
    assert (await conn.read_snapshot("orders", snaps[0]["snapshot_id"])).row_count == 3


@pytest.mark.parametrize("sql", [
    "SELECT * FROM read_csv_auto('s3://other-bucket/secret.csv')",
    "SELECT * FROM iceberg_scan('s3://other-bucket/t')",
    "SELECT * FROM read_parquet('s3://warehouse/retail/orders/data/x.parquet?s3_endpoint=evil.example.com')",
])
async def test_live_escapes_refused(conn, sql):
    with pytest.raises((ReadOnlyQueryError, PermissionError)):
        await conn.execute(sql)


async def test_live_runtime_sandbox(conn):
    with pytest.raises(Exception, match="(?i)permission|disabled"):
        await conn._run(lambda cur: cur.execute(
            "SELECT * FROM read_csv_auto('s3://other-bucket/secret.csv')").fetchall())
