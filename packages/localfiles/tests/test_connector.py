"""LocalFilesConnector end to end over a real folder (no mocks)."""

from __future__ import annotations

import pytest
from datalic_db_core.read_guard import ReadOnlyQueryError

from datalic_localfiles import CAPABILITIES, LocalFilesConnector
from datalic_localfiles.authoring import AUTHORING_GUIDANCE

READ_ONLY_ERRORS = (ReadOnlyQueryError, PermissionError)


@pytest.fixture()
async def conn(retail):
    root, _ = retail
    c = LocalFilesConnector({"roots": [str(root)], "query_timeout_seconds": 30})
    await c.connect()
    yield c
    await c.disconnect()


async def test_catalog_lists_every_format(conn):
    names = {t["name"] for t in await conn.list_tables()}
    assert names == {
        "products", "stores", "customers", "feedback__reviews", "inventory", "orders",
        "planning__stores", "planning__staff",
    }


async def test_hidden_unsupported_and_escaping_symlinks_are_skipped(conn):
    names = {t["name"] for t in await conn.list_tables()}
    assert "hidden" not in names and "readme" not in names
    assert "linked_secret" not in names


async def test_describe_types_and_cheap_parquet_counts(conn):
    products = await conn.describe_table("products")
    types = {c.name: c.native_type for c in products.columns}
    assert types["product_id"] == "BIGINT" and types["price"] == "DOUBLE"
    assert products.row_count is None  # CSV is not counted by default
    inventory = await conn.describe_table("inventory")
    assert inventory.row_count == 5


async def test_partitioned_folder_is_one_table_with_partition_columns(conn):
    res = await conn.execute(
        "SELECT region, year, count(*) AS n, sum(amount) AS revenue "
        "FROM orders GROUP BY ALL ORDER BY region, year"
    )
    assert [(r["region"], r["year"], r["n"]) for r in res.rows] == [
        ("east", 2024, 1), ("east", 2025, 2), ("west", 2024, 2), ("west", 2025, 1),
    ]
    stats = await conn.get_table_stats("orders")
    assert stats.extra["partition_keys"] == ["region", "year"]
    assert stats.extra["file_count"] == 4


async def test_join_across_formats(conn):
    res = await conn.execute(
        "SELECT p.category, sum(o.amount) AS revenue FROM orders o "
        "JOIN products p USING (product_id) JOIN stores s USING (store_id) "
        "GROUP BY 1 ORDER BY revenue DESC LIMIT 1"
    )
    assert res.rows[0]["category"] == "tents"


async def test_excel_sheets_and_jsonl(conn):
    staff = await conn.execute("SELECT name FROM planning__staff ORDER BY name")
    assert [r["name"] for r in staff.rows] == ["Ana", "Ben"]
    reviews = await conn.execute("SELECT avg(stars) AS s FROM feedback__reviews")
    assert reviews.rows[0]["s"] == 4.0


async def test_direct_table_function_inside_root(conn, retail):
    root, _ = retail
    res = await conn.execute(f"SELECT count(*) AS n FROM read_parquet('{root}/orders/**/*.parquet')")
    assert res.rows[0]["n"] == 6


@pytest.mark.parametrize("sql", [
    "SELECT * FROM read_csv_auto('{outside}/secret.csv')",
    "SELECT * FROM read_csv_auto('{root}/../outside/secret.csv')",
    "SELECT * FROM read_csv_auto('{root}/linked_secret.csv')",
    "SELECT * FROM '{outside}/secret.csv'",
    "SELECT * FROM read_text('/etc/passwd')",
    "SELECT * FROM read_parquet('s3://any/x.parquet')",
    "SELECT * FROM iceberg_scan('{root}/orders')",
    "COPY (SELECT 1) TO '{root}/out.csv'",
    "INSTALL httpfs",
    "ATTACH '{root}/x.duckdb'",
])
async def test_escapes_are_refused(conn, retail, sql):
    root, outside = retail
    with pytest.raises(READ_ONLY_ERRORS):
        await conn.execute(sql.format(root=root, outside=outside))
    assert not (root / "out.csv").exists()


async def test_paging_sort_and_counts(conn):
    page = await conn.read_rows("products", limit=2, offset=1, order_by="price", order_dir="desc")
    assert [r["product_id"] for r in page.rows] == [4, 2]
    assert await conn.count_rows("products") == 5
    assert await conn.count_query("SELECT * FROM orders WHERE amount > 200") == 5
    sample = await conn.sample("stores", limit=2)
    assert sample.row_count == 2
    trunc = await conn.execute("SELECT * FROM range(50)", max_rows=10)
    assert trunc.truncated and trunc.row_count == 10


async def test_unknown_sort_direction_raises(conn):
    with pytest.raises(ValueError, match="unknown sort direction"):
        await conn.read_rows("products", limit=1, order_by="price", order_dir="sideways")


async def test_unknown_table_raises(conn):
    with pytest.raises(ValueError, match="unknown table"):
        await conn.describe_table("nope")


async def test_analyze_column_runs_guarded(conn):
    res = await conn.analyze_column("products", "price")
    assert res is not None


async def test_native_listing_and_stats(conn, retail):
    root, _ = retail
    files = await conn.list_files()
    paths = {f["path"] for f in files}
    assert "orders/region=west/year=2024/part-0.parquet" in paths
    assert await conn.list_roots() == [str(root.resolve())]
    with pytest.raises(ValueError):
        await conn.list_files("/etc")
    stats = await conn.get_database_stats()
    assert stats.table_count == 8 and stats.total_size_bytes > 0
    scope = await conn.introspect_scope()
    assert len(scope["objects"]) == 8


async def test_refresh_picks_up_new_files(conn, retail):
    root, _ = retail
    (root / "returns.csv").write_text("order_id,reason\n1001,size\n")
    assert await conn.refresh() == 9
    res = await conn.execute("SELECT reason FROM returns")
    assert res.rows == [{"reason": "size"}]


async def test_test_connection_and_version(conn):
    assert await conn.test_connection()
    assert (await conn.get_version()).startswith("DuckDB")


async def test_missing_root_fails_test_connection(tmp_path):
    c = LocalFilesConnector({"path": str(tmp_path / "nope")})
    assert not await c.test_connection()


def test_config_requires_roots():
    with pytest.raises(ValueError, match="roots"):
        LocalFilesConnector({})


def test_entry_point_key_and_guidance():
    from importlib.metadata import entry_points

    eps = {ep.name: ep.value for ep in entry_points(group="datalic.connectors")}
    assert eps.get("files") == "datalic_localfiles:LocalFilesConnector"
    assert LocalFilesConnector.database_type == "files"
    assert LocalFilesConnector.authoring_guidance == AUTHORING_GUIDANCE
    assert CAPABILITIES.write is False


def test_read_guard_wrapper(retail):
    from datalic_duckdb.scoped.path_scope import PathScope

    from datalic_localfiles.read_guard import enforce_localfiles_read_only

    root, outside = retail
    scope = PathScope.from_roots([str(root)])
    enforce_localfiles_read_only(f"SELECT * FROM read_csv_auto('{root}/products.csv')", scope)
    with pytest.raises(ReadOnlyQueryError):
        enforce_localfiles_read_only(f"SELECT * FROM read_csv_auto('{outside}/secret.csv')", scope)
    with pytest.raises(ReadOnlyQueryError):  # lake scans are not a local-files family
        enforce_localfiles_read_only(f"SELECT * FROM delta_scan('{root}/orders')", scope)
