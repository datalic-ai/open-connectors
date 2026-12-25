"""Unit tests for the Spanner connector — a fake runner stands in for the database."""

from __future__ import annotations

import datetime as dt
from decimal import Decimal

import pytest

from datalic_spanner import SpannerConnector, enforce_spanner_read_only
from datalic_spanner.connector import plain
from datalic_db_core.read_guard import ReadOnlyQueryError


class Fake:
    """Routes SQL to canned answers by substring; records what was sent."""

    def __init__(self) -> None:
        self.sent: list[str] = []
        self.answers: list[tuple[str, list[str], list[tuple]]] = []

    def on(self, needle: str, cols: list[str], rows: list[tuple]) -> None:
        self.answers.insert(0, (needle, cols, rows))

    def __call__(self, sql: str):
        self.sent.append(sql)
        for needle, cols, rows in self.answers:
            if needle in sql:
                return cols, rows
        return ["x"], [(1,)]


def conn(dialect: str = "googlesql") -> tuple[SpannerConnector, Fake]:
    f = Fake()
    return SpannerConnector({}, runner=f, dialect=dialect), f


def test_missing_config_is_refused():
    with pytest.raises(ValueError, match="project"):
        SpannerConnector({"instance": "i", "database": "d"})


def test_unknown_dialect_raises():
    with pytest.raises(ValueError, match="dialect"):
        SpannerConnector({}, runner=Fake(), dialect="mysql")


@pytest.mark.parametrize("sql", [
    "SELECT 1", "SELECT `id` FROM `orders` WHERE status = 'paid' LIMIT 5",
    "WITH t AS (SELECT * FROM orders) SELECT COUNT(*) FROM t",
    "SELECT SAFE_CAST(amount AS FLOAT64) FROM orders",
])
def test_googlesql_reads_pass(sql):
    enforce_spanner_read_only(sql)


@pytest.mark.parametrize("sql", [
    "DELETE FROM orders WHERE true", "UPDATE orders SET a = 1 WHERE true",
    "INSERT INTO orders (id) VALUES (1)", "DROP TABLE orders", "CREATE TABLE t (id INT64) PRIMARY KEY (id)",
    "SELECT 1; DELETE FROM orders WHERE true", "SELECT GET_NEXT_SEQUENCE_VALUE(SEQUENCE s)",
    "SELECT PENDING_COMMIT_TIMESTAMP()",
])
def test_googlesql_writes_refused(sql):
    with pytest.raises(ReadOnlyQueryError):
        enforce_spanner_read_only(sql)


def test_postgresql_dialect_guard():
    enforce_spanner_read_only('SELECT "id"::text FROM customers', dialect="postgresql")
    with pytest.raises(ReadOnlyQueryError):
        enforce_spanner_read_only("SELECT nextval('s')", dialect="postgresql")


async def test_execute_refuses_before_running():
    c, f = conn()
    with pytest.raises(PermissionError):
        await c.execute("DELETE FROM orders WHERE true")
    assert f.sent == []


async def test_execute_wraps_with_cap_sort_and_offset():
    c, f = conn()
    f.on("FROM (SELECT", ["id"], [(1,), (2,), (3,)])
    res = await c.execute("SELECT id FROM orders;", max_rows=2, order_by="id", order_dir="desc", offset=4)
    assert f.sent[-1] == "SELECT * FROM (SELECT id FROM orders) AS _q ORDER BY `id` DESC LIMIT 3 OFFSET 4"
    assert res.truncated and res.row_count == 2


async def test_quoting_follows_the_dialect():
    g, fg = conn()
    await g.read_rows("orders", limit=5)
    assert "FROM `orders` LIMIT 5" in fg.sent[-1]
    p, fp = conn("postgresql")
    await p.read_rows("orders", limit=5)
    assert 'FROM "public"."orders" LIMIT 5' in fp.sent[-1]
    assert "PostgreSQL" in p.authoring_guidance and "GoogleSQL" in g.authoring_guidance


async def test_list_tables_shapes_and_view_detection():
    c, f = conn()
    f.on("FROM INFORMATION_SCHEMA.TABLES", ["s", "n", "t"],
         [("", "orders", "BASE TABLE"), ("", "big", "VIEW"), ("sales", "x", "BASE TABLE")])
    tables = await c.list_tables()
    assert tables[0] == {"name": "orders", "schema": None, "table_type": "TABLE", "fully_qualified": "`orders`"}
    assert tables[1]["table_type"] == "VIEW"
    assert tables[2]["fully_qualified"] == "`sales`.`x`"
    assert "NOT IN ('INFORMATION_SCHEMA', 'SPANNER_SYS')" in f.sent[-1]


async def test_describe_table_marks_keys():
    c, f = conn()
    f.on("FROM INFORMATION_SCHEMA.COLUMNS", ["c", "t", "n"], [("id", "INT64", "NO"), ("cid", "INT64", "YES")])
    f.on("FROM INFORMATION_SCHEMA.INDEX_COLUMNS", ["c"], [("id",)])
    f.on("FOREIGN KEY", ["c", "rt", "rc"], [("cid", "customers", "id")])
    f.on("FROM INFORMATION_SCHEMA.TABLES", ["s", "n", "t"], [("", "orders", "BASE TABLE")])
    d = await c.describe_table("orders")
    cols = {x.name: x for x in d.columns}
    assert cols["id"].primary_key and not cols["id"].nullable and cols["id"].data_type == "integer"
    assert cols["cid"].foreign_key == "customers.id"


async def test_describe_missing_table_raises():
    c, f = conn()
    f.on("FROM INFORMATION_SCHEMA.COLUMNS", ["c", "t", "n"], [])
    with pytest.raises(ValueError, match="not found"):
        await c.describe_table("nope")


async def test_analyze_column_names_default_schema_tables_bare():
    """GoogleSQL's default schema has no name; column analysis used to fail with "Empty schema name"."""
    c, f = conn()
    f.on("FROM INFORMATION_SCHEMA.COLUMNS", ["c", "t", "n"], [("amount", "NUMERIC", "YES")])
    f.on("COUNT(*) AS row_count", ["row_count", "non_null_count", "distinct_count", "min_val", "max_val",
                                   "avg_val", "stddev_val"], [(5, 4, 4, 10, 50, 30.0, 17.0)])
    env = await c.analyze_column("orders", "amount")
    core = next(s for s in f.sent if "row_count" in s)
    assert "FROM `orders`" in core and "AVG(CAST(`amount` AS FLOAT64))" in core
    assert env["row_count"] == 5 and env["null_count"] == 1


async def test_count_query_guards():
    c, f = conn()
    f.on("COUNT(*) FROM (", ["n"], [(7,)])
    assert await c.count_query("SELECT * FROM orders") == 7
    with pytest.raises(PermissionError):
        await c.count_query("DELETE FROM orders WHERE true")


async def test_version_names_the_dialect():
    c, _ = conn("postgresql")
    assert await c.get_version() == "Spanner (PostgreSQL interface)"


def test_plain_values():
    assert plain(Decimal("1.5")) == Decimal("1.5")
    assert plain(dt.date(2026, 1, 2)) == "2026-01-02"
    assert plain(b"\x00\x01") == "AAE="
    assert plain({"a": [dt.datetime(2026, 1, 2, 3, 4)]}) == {"a": ["2026-01-02T03:04:00"]}


async def test_write_refused_before_connecting():
    """A write on a not-yet-connected source must be refused without opening a connection
    (the dialect is unknown until then; a write is a write in both dialects)."""
    c = SpannerConnector({"project": "p", "instance": "i", "database": "d"})
    with pytest.raises(PermissionError):
        await c.execute("DELETE FROM orders WHERE true")
    assert c._database is None
