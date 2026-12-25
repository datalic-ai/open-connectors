"""IcebergConnector over a real pyiceberg SQL catalog on the local filesystem."""

from __future__ import annotations

import pytest
from datalic_db_core.read_guard import ReadOnlyQueryError

from datalic_iceberg import IcebergConnector
from datalic_iceberg.connector import storage_from_catalog_properties
from tests.retail_lake import seed_retail

READ_ONLY_ERRORS = (ReadOnlyQueryError, PermissionError)


@pytest.fixture()
def warehouse(tmp_path):
    from pyiceberg.catalog import load_catalog

    wh = tmp_path / "warehouse"
    wh.mkdir()
    props = {"name": "seed", "type": "sql", "uri": f"sqlite:///{wh}/catalog.db", "warehouse": f"file://{wh}"}
    seed_retail(load_catalog("seed", **{k: v for k, v in props.items() if k != "name"}))
    (tmp_path / "secret.csv").write_text("token\nhunter2\n")
    return props, wh, tmp_path


@pytest.fixture()
async def conn(warehouse):
    props, _, _ = warehouse
    c = IcebergConnector({"catalog": props})
    await c.connect()
    yield c
    await c.disconnect()


async def test_catalog_and_metadata(conn):
    assert {t["name"] for t in await conn.list_tables()} == {"orders", "products"}
    assert await conn.list_namespaces() == ["retail"]
    stats = await conn.get_table_stats("orders")
    assert stats.row_count == 6
    assert stats.extra["snapshot_count"] == 2
    assert stats.extra["partition_fields"][0]["name"] == "region"


async def test_query_current_snapshot(conn):
    res = await conn.execute(
        "SELECT p.category, sum(o.amount) AS revenue FROM orders o "
        "JOIN products p USING (product_id) GROUP BY 1 ORDER BY revenue DESC"
    )
    assert res.rows[0]["category"] == "tents"
    assert (await conn.describe_table("orders")).row_count == 6


async def test_snapshots_and_time_travel(conn):
    snaps = await conn.list_snapshots("orders")
    assert [s["total_records"] for s in snaps] == [3, 6]
    assert snaps[-1]["is_current"] and not snaps[0]["is_current"]
    past = await conn.read_snapshot("orders", snaps[0]["snapshot_id"])
    assert past.row_count == 3
    with pytest.raises(ValueError):
        await conn.read_snapshot("orders", "1; DROP TABLE x")  # type: ignore[arg-type]


async def test_partition_spec_and_properties(conn):
    spec = await conn.get_partition_spec("orders")
    assert spec == [{"name": "region", "source_column": "region", "transform": "identity"}]
    assert isinstance(await conn.get_table_properties("orders"), dict)


async def test_iceberg_functions_in_scope(conn):
    ds = conn._dataset("orders")
    md = ds.meta["metadata_location"]
    res = await conn.execute(f"SELECT count(*) AS n FROM iceberg_snapshots('{md}')")
    assert res.rows[0]["n"] == 2


@pytest.mark.parametrize("sql", [
    "SELECT * FROM read_csv_auto('{tmp}/secret.csv')",
    "SELECT * FROM iceberg_scan('{tmp}/elsewhere/table')",
    "SELECT * FROM iceberg_scan('s3://other/warehouse/t')",
    "SELECT * FROM read_text('/etc/passwd')",
    "SELECT * FROM delta_scan('{wh}/retail/orders')",
    "COPY (SELECT * FROM orders) TO '{wh}/out.parquet'",
    "ATTACH '{wh}/catalog.db' AS c (TYPE sqlite)",
    "INSTALL httpfs",
])
async def test_escapes_refused(conn, warehouse, sql):
    _, wh, tmp = warehouse
    with pytest.raises(READ_ONLY_ERRORS):
        await conn.execute(sql.format(tmp=tmp, wh=wh))


async def test_runtime_sandbox_holds_without_guard(conn, warehouse):
    _, _, tmp = warehouse
    with pytest.raises(Exception, match="(?i)permission|disabled"):
        await conn._run(lambda cur: cur.execute(
            f"SELECT * FROM read_csv_auto('{tmp}/secret.csv')").fetchall())


async def test_namespace_allowlist(warehouse):
    props, _, _ = warehouse
    from pyiceberg.exceptions import NoSuchNamespaceError

    c = IcebergConnector({"catalog": props, "namespaces": ["nope"]})
    with pytest.raises(NoSuchNamespaceError):
        await c.connect()


def test_unknown_catalog_type_raises():
    with pytest.raises(ValueError, match="unknown iceberg catalog type"):
        IcebergConnector({"catalog": {"type": "nessie-ish"}})


def test_catalog_required():
    with pytest.raises(ValueError, match="catalog"):
        IcebergConnector({})


def test_storage_from_catalog_properties():
    out = storage_from_catalog_properties({
        "s3.endpoint": "http://minio:9000", "s3.access-key-id": "a",
        "s3.secret-access-key": "b", "s3.region": "us-east-1", "s3.path-style-access": "true",
    })
    assert out == {"endpoint": "http://minio:9000", "access_key_id": "a",
                   "secret_access_key": "b", "region": "us-east-1", "url_style": "path"}


def test_entry_point():
    from importlib.metadata import entry_points

    eps = {ep.name: ep.value for ep in entry_points(group="datalic.connectors")}
    assert eps.get("iceberg") == "datalic_iceberg:IcebergConnector"
