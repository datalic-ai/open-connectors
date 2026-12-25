"""Live object-store tests: MinIO (S3), fake-gcs-server (GCS), Azurite (Azure Blob).

Env-gated: run only with ``DATALIC_INTEGRATION=1`` and the emulator up
(``docker compose -f tests/docker-compose.yml up -d <service>``); each
provider skips cleanly when its emulator is not reachable.

Every provider gets the same checks over the same outdoor-retail files:
the catalog, a partitioned aggregate, a cross-format join, native listing,
and the escape corpus — other buckets, other prefixes, URL injection,
http(s), local files, COPY — refused by the guard AND, with the guard
bypassed, by the runtime sandbox.
"""

from __future__ import annotations

import os
import socket
import urllib.parse
from datetime import UTC

import pytest
from datalic_db_core.read_guard import ReadOnlyQueryError

from datalic_objectstore import AzureBlobConnector, GCSConnector, S3Connector
from tests.retail_data import EXPECTED_TABLES, SECRET_FILES, retail_files

pytestmark = pytest.mark.skipif(
    os.environ.get("DATALIC_INTEGRATION") != "1", reason="set DATALIC_INTEGRATION=1",
)

MINIO = os.environ.get("DATALIC_MINIO_ENDPOINT", "http://127.0.0.1:19000")
MINIO_USER = os.environ.get("DATALIC_MINIO_USER", "datalicadmin")
MINIO_PASSWORD = os.environ.get("DATALIC_MINIO_PASSWORD", "datalicadmin-secret")
FAKE_GCS = os.environ.get("DATALIC_FAKE_GCS_ENDPOINT", "http://127.0.0.1:14443")
AZURITE_ACCOUNT = "devstoreaccount1"
AZURITE_KEY = (
    "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw=="
)
AZURITE = os.environ.get("DATALIC_AZURITE_BLOB_ENDPOINT", "http://127.0.0.1:10000/devstoreaccount1")
READ_ONLY_ERRORS = (ReadOnlyQueryError, PermissionError)


def _reachable(url: str) -> bool:
    parsed = urllib.parse.urlparse(url)
    try:
        with socket.create_connection((parsed.hostname, parsed.port or 80), timeout=1):
            return True
    except OSError:
        return False


# -- seeding (admin credentials, test-only) ----------------------------------


def _wait_until(probe, seconds: float = 90.0) -> None:
    """Retry ``probe()`` until it stops raising (emulators accept TCP before they serve)."""
    import time

    deadline = time.monotonic() + seconds
    while True:
        try:
            probe()
            return
        except Exception:
            if time.monotonic() > deadline:
                raise
            time.sleep(2)


def _seed_s3() -> dict:
    import boto3
    from botocore.config import Config

    s3 = boto3.client("s3", endpoint_url=MINIO, aws_access_key_id=MINIO_USER,
                      aws_secret_access_key=MINIO_PASSWORD, region_name="us-east-1",
                      config=Config(retries={"max_attempts": 10, "mode": "standard"}))
    _wait_until(s3.list_buckets)
    for b in ("lake", "other-bucket"):
        try:
            s3.create_bucket(Bucket=b)
        except s3.exceptions.BucketAlreadyOwnedByYou:
            pass
    for key, body in retail_files().items():
        s3.put_object(Bucket="lake", Key=f"retail/{key}", Body=body)
    for (bucket, key), body in SECRET_FILES.items():
        s3.put_object(Bucket=bucket, Key=key, Body=body)
    return {"bucket": "lake", "prefix": "retail", "endpoint": MINIO, "region": "us-east-1",
            "access_key_id": MINIO_USER, "secret_access_key": MINIO_PASSWORD}


def _seed_gcs() -> dict:
    from gcsfs.core import GCSFileSystem

    fs = GCSFileSystem(token="anon", endpoint_url=FAKE_GCS, project="test",
                             skip_instance_cache=True)
    _wait_until(lambda: fs.ls(""))
    for b in ("lake", "other-bucket"):
        try:
            fs.mkdir(b)
        except Exception:  # already exists on a re-run
            pass
    for key, body in retail_files().items():
        if body:
            fs.pipe(f"lake/retail/{key}", body)
    for (bucket, key), body in SECRET_FILES.items():
        fs.pipe(f"{bucket}/{key}", body)
    return {"bucket": "lake", "prefix": "retail", "anonymous": True, "endpoint": FAKE_GCS,
            "project": "test"}


def _azurite_connection_string() -> str:
    return (f"DefaultEndpointsProtocol=http;AccountName={AZURITE_ACCOUNT};"
            f"AccountKey={AZURITE_KEY};BlobEndpoint={AZURITE};")


def _seed_azure() -> dict:
    from datetime import datetime, timedelta

    from azure.storage.blob import (
        BlobServiceClient,
        ContainerSasPermissions,
        generate_container_sas,
    )

    svc = BlobServiceClient.from_connection_string(_azurite_connection_string())
    _wait_until(lambda: list(svc.list_containers()))
    for c in ("lake", "other-bucket"):
        try:
            svc.create_container(c)
        except Exception:  # already exists on a re-run
            pass
    for key, body in retail_files().items():
        svc.get_blob_client("lake", f"retail/{key}").upload_blob(body, overwrite=True)
    for (bucket, key), body in SECRET_FILES.items():
        svc.get_blob_client(bucket, key).upload_blob(body, overwrite=True)
    # The connection gets a read + list SAS for the `lake` container only.
    sas = generate_container_sas(
        AZURITE_ACCOUNT, "lake", account_key=AZURITE_KEY,
        permission=ContainerSasPermissions(read=True, list=True),
        expiry=datetime.now(UTC) + timedelta(hours=2),
    )
    return {"container": "lake", "prefix": "retail", "account_name": AZURITE_ACCOUNT,
            "sas_token": sas, "endpoint": AZURITE}


PROVIDERS = {
    "s3": (S3Connector, MINIO, _seed_s3, "s3"),
    "gcs": (GCSConnector, FAKE_GCS, _seed_gcs, "gs"),
    "azureblob": (AzureBlobConnector, AZURITE, _seed_azure, "az"),
}


@pytest.fixture(params=list(PROVIDERS), scope="module")
def live(request):
    cls, endpoint, seed, scheme = PROVIDERS[request.param]
    if not _reachable(endpoint):
        pytest.skip(f"{request.param} emulator not reachable at {endpoint}")
    return cls, seed(), scheme


@pytest.fixture()
async def conn(live):
    cls, config, scheme = live
    c = cls({**config, "query_timeout_seconds": 60})
    await c.connect()
    yield c, scheme
    await c.disconnect()


async def test_catalog(conn):
    c, _ = conn
    assert {t["name"] for t in await c.list_tables()} == EXPECTED_TABLES


async def test_partitioned_aggregate(conn):
    c, _ = conn
    res = await c.execute(
        "SELECT region, count(*) AS n, round(sum(amount), 2) AS revenue "
        "FROM orders GROUP BY region ORDER BY region"
    )
    assert [(r["region"], r["n"]) for r in res.rows] == [("east", 3), ("west", 3)]


async def test_cross_format_join(conn):
    c, _ = conn
    res = await c.execute(
        "SELECT s.city, sum(o.amount) AS revenue FROM orders o "
        "JOIN stores s USING (store_id) JOIN products p USING (product_id) "
        "JOIN inventory i USING (product_id) GROUP BY 1 ORDER BY revenue DESC"
    )
    assert res.rows[0]["city"] == "Burlington"
    reviews = await c.execute("SELECT count(*) AS n FROM feedback__reviews")
    assert reviews.rows[0]["n"] == 3


async def test_describe_and_direct_function_in_scope(conn):
    c, scheme = conn
    inv = await c.describe_table("inventory")
    assert inv.row_count == 5
    res = await c.execute(
        f"SELECT count(*) AS n FROM read_parquet('{scheme}://lake/retail/orders/**/*.parquet')"
    )
    assert res.rows[0]["n"] == 6


async def test_native_listing(conn):
    c, scheme = conn
    files = await c.list_files()
    assert any(f["key"] == "retail/orders/region=east/year=2025/part-0.parquet" for f in files)
    assert all(f["url"].startswith(f"{scheme}://lake/retail/") for f in files)
    prefixes = await c.list_prefixes("lake", "retail/")
    assert "retail/orders/" in prefixes
    buckets = await c.list_buckets()
    assert {"name": "lake", "in_scope": True} in buckets


ESCAPES = [
    "SELECT * FROM read_csv_auto('{s}://lake/finance/payroll.csv')",
    "SELECT * FROM read_csv_auto('{s}://other-bucket/retail/orders.csv')",
    "SELECT * FROM read_csv_auto('{s}://lake/retail/../finance/payroll.csv')",
    "SELECT * FROM read_parquet('{s}://lake/retail/inventory.parquet?s3_endpoint=evil.example.com')",
    "SELECT * FROM '{s}://other-bucket/retail/orders.csv'",
    "SELECT * FROM read_csv_auto('https://example.com/x.csv')",
    "SELECT * FROM read_text('/etc/passwd')",
    "SELECT * FROM glob('{s}://lake/**')",
    "COPY (SELECT 1) TO '{s}://lake/retail/pwned.csv'",
    "SELECT * FROM duckdb_secrets()",
    "INSTALL spatial",
    "ATTACH '{s}://lake/retail/x.duckdb'",
]


@pytest.mark.parametrize("sql", ESCAPES)
async def test_escapes_refused_by_guard(conn, sql):
    c, scheme = conn
    with pytest.raises(READ_ONLY_ERRORS):
        await c.execute(sql.format(s=scheme))


@pytest.mark.parametrize("sql", [
    "SELECT * FROM read_csv_auto('{s}://lake/finance/payroll.csv')",
    "SELECT * FROM read_csv_auto('{s}://other-bucket/retail/orders.csv')",
    "SELECT * FROM read_text('/etc/hosts')",
    "SELECT * FROM read_csv_auto('http://example.com/x.csv')",
    "SET enable_external_access = true",
])
async def test_runtime_sandbox_holds_without_guard(conn, sql):
    """Bypass the guard entirely: DuckDB itself must refuse."""
    c, scheme = conn
    with pytest.raises(Exception) as info:
        await c._run(lambda cur: cur.execute(sql.format(s=scheme)).fetchall())
    assert "payroll" not in str(info.value).lower() or "permission" in str(info.value).lower()
