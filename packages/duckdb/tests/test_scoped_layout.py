"""Dataset planning — how a file listing becomes catalog tables."""

from __future__ import annotations

import pytest

from datalic_duckdb.scoped.layout import (
    FileEntry,
    detect_format,
    plan_datasets,
    reader_sql,
    sanitize_name,
    unique_names,
)


@pytest.mark.parametrize("path,fmt", [
    ("a.csv", "csv"), ("a.CSV", "csv"), ("a.csv.gz", "csv"), ("a.tsv", "tsv"),
    ("a.json", "json"), ("a.jsonl", "jsonl"), ("a.ndjson", "jsonl"),
    ("a.parquet", "parquet"), ("a.xlsx", "xlsx"), ("a.txt", None), ("a.xls", None),
])
def test_detect_format(path, fmt):
    assert detect_format(path) == fmt


def test_sanitize_name():
    assert sanitize_name("Sales/2024/Orders Q1") == "sales__2024__orders_q1"
    assert sanitize_name("2024") == "t_2024"
    assert sanitize_name("***") == "table"


def test_unique_names():
    assert unique_names(["a", "a", "b", "a"]) == ["a", "a_2", "b", "a_3"]


def test_reader_sql_unknown_format_raises():
    with pytest.raises(ValueError, match="unknown file format"):
        reader_sql("avro", "/x.avro")


def test_reader_sql_quotes_the_path():
    assert reader_sql("csv", "/r/it's.csv") == "read_csv_auto('/r/it''s.csv')"


def test_plan_groups_hive_partitions_and_keeps_single_files():
    files = [
        FileEntry("orders/region=west/year=2024/part-0.parquet", 10),
        FileEntry("orders/region=east/year=2024/part-0.parquet", 20),
        FileEntry("products.csv", 5),
        FileEntry("reviews.jsonl", 5),
        FileEntry("notes.txt", 1),
        FileEntry("_SUCCESS", 0),
        FileEntry("book.xlsx", 9),
    ]
    plan = plan_datasets("s3://lake/retail/", files, excel_sheets={"book.xlsx": ["Stores", "Staff"]})
    by_name = {d.name: d for d in plan.datasets}
    assert set(by_name) == {"orders", "products", "reviews", "book__stores", "book__staff"}
    orders = by_name["orders"]
    assert orders.kind == "partitioned"
    assert orders.meta["partition_keys"] == ["region", "year"]
    assert orders.meta["file_count"] == 2
    assert orders.location == "s3://lake/retail/orders/**/*.parquet"
    assert "hive_partitioning = true" in orders.source_sql
    assert orders.count_is_cheap
    assert "format = 'newline_delimited'" in by_name["reviews"].source_sql
    assert "sheet = 'Stores'" in by_name["book__stores"].source_sql
    assert "notes.txt" in plan.skipped and "_SUCCESS" in plan.skipped


def test_plan_caps_dataset_count():
    files = [FileEntry(f"f{i}.csv") for i in range(10)]
    assert len(plan_datasets("/r/", files, max_datasets=3).datasets) == 3
