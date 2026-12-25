"""DeltaConnector over real Delta tables on the local filesystem."""

from __future__ import annotations

import pytest
from datalic_db_core.read_guard import ReadOnlyQueryError

from datalic_delta import DeltaConnector
from datalic_delta.connector import deltalake_storage_options
from tests.retail_delta import seed_retail

READ_ONLY_ERRORS = (ReadOnlyQueryError, PermissionError)


@pytest.fixture()
def lake(tmp_path):
    base = tmp_path / "lake"
    uris = seed_retail(str(base))
    (tmp_path / "secret.csv").write_text("token\nhunter2\n")
    return base, uris, tmp_path


@pytest.fixture()
async def conn(lake):
    base, _, _ = lake
    c = DeltaConnector({"root": str(base)})
    await c.connect()
    yield c
    await c.disconnect()


async def test_root_discovery_and_stats(conn):
    assert {t["name"] for t in await conn.list_tables()} == {"orders", "products"}
    stats = await conn.get_table_stats("orders")
    assert stats.row_count == 6 and stats.extra["version"] == 1
    assert stats.extra["partition_columns"] == ["region"]
    assert stats.extra["file_count"] == 4


async def test_query_latest_version(conn):
    res = await conn.execute(
        "SELECT o.region, count(*) AS n, sum(o.amount) AS revenue FROM orders o "
        "JOIN products p USING (product_id) GROUP BY 1 ORDER BY 1"
    )
    assert [(r["region"], r["n"]) for r in res.rows] == [("east", 3), ("west", 3)]
    assert (await conn.describe_table("orders")).row_count == 6


async def test_history_and_time_travel(conn):
    versions = await conn.list_versions("orders")
    assert [v["version"] for v in versions] == [1, 0]
    v0 = await conn.read_version("orders", 0)
    assert v0.row_count == 3
    with pytest.raises(ValueError):
        await conn.read_version("orders", "0) UNION SELECT 1 --")  # type: ignore[arg-type]


async def test_partitions_and_files(conn):
    assert await conn.get_partition_columns("orders") == ["region"]
    files = await conn.list_table_files("orders")
    assert {f["partition"]["region"] for f in files} == {"east", "west"}
    assert sum(f["num_records"] for f in files) == 6


async def test_explicit_tables_mapping(lake):
    _, uris, _ = lake
    c = DeltaConnector({"tables": {"sales": uris["orders"]}})
    await c.connect()
    try:
        assert [t["name"] for t in await c.list_tables()] == ["sales"]
        assert await c.count_rows("sales") == 6
        with pytest.raises(READ_ONLY_ERRORS):  # products is not configured → out of scope
            await c.execute(f"SELECT * FROM delta_scan('{uris['products']}')")
    finally:
        await c.disconnect()


@pytest.mark.parametrize("sql", [
    "SELECT * FROM read_csv_auto('{tmp}/secret.csv')",
    "SELECT * FROM delta_scan('{tmp}')",
    "SELECT * FROM delta_scan('s3://other/t')",
    "SELECT * FROM iceberg_scan('{base}/orders')",
    "SELECT * FROM read_text('/etc/passwd')",
    "COPY orders TO '{base}/orders/pwned.parquet'",
    "INSTALL httpfs",
    "LOAD delta",
])
async def test_escapes_refused(conn, lake, sql):
    base, _, tmp = lake
    with pytest.raises(READ_ONLY_ERRORS):
        await conn.execute(sql.format(base=base, tmp=tmp))


async def test_runtime_sandbox_holds_without_guard(conn, lake):
    _, _, tmp = lake
    with pytest.raises(Exception, match="(?i)permission|disabled"):
        await conn._run(lambda cur: cur.execute(
            f"SELECT * FROM read_csv_auto('{tmp}/secret.csv')").fetchall())


def test_config_required():
    with pytest.raises(ValueError, match="tables"):
        DeltaConnector({})


def test_bad_tables_type_raises():
    c = DeltaConnector({"tables": 42})
    with pytest.raises(ValueError, match="mapping"):
        c._table_uris()


def test_storage_options_mapping():
    s3 = deltalake_storage_options("s3://lake/t", {
        "access_key_id": "a", "secret_access_key": "b", "endpoint": "http://127.0.0.1:19000",
    })
    assert s3["AWS_ENDPOINT_URL"] == "http://127.0.0.1:19000"
    assert s3["AWS_ALLOW_HTTP"] == "true"
    assert deltalake_storage_options("/local/t", {}) == {}
    az = deltalake_storage_options("az://c/t", {"account_name": "acct", "sas_token": "?sv=1"})
    assert az["AZURE_STORAGE_SAS_TOKEN"] == "sv=1"
    with pytest.raises(ValueError):
        deltalake_storage_options("ftp://x/t", {})


def test_entry_point():
    from importlib.metadata import entry_points

    eps = {ep.name: ep.value for ep in entry_points(group="datalic.connectors")}
    assert eps.get("delta") == "datalic_delta:DeltaConnector"
