"""Unit tests (always) and live tests (DATALIC_INTEGRATION=1 with a seeded node)."""
from __future__ import annotations

import datetime as dt
import decimal
import os
import uuid

import pytest

from datalic_cassandra import CassandraConnector, assert_cql_read_only
from datalic_cassandra.connector import CqlWriteRefused, coerce_key, plain


@pytest.mark.parametrize("cql", ["SELECT * FROM shop.t", "select a from t where k = 1;", "  -- note\nSELECT a FROM t"])
def test_reads_pass(cql: str) -> None:
    assert assert_cql_read_only(cql).upper().startswith("SELECT")


@pytest.mark.parametrize("cql", ["INSERT INTO t (a) VALUES (1)", "DROP TABLE t", "SELECT * FROM t; DROP TABLE t",
                                 "BEGIN BATCH DELETE FROM t WHERE k=1 APPLY BATCH", "", "TRUNCATE t",
                                 "SELECT * FROM t WHERE x IN (SELECT 1); DELETE FROM t"])
def test_writes_are_refused(cql: str) -> None:
    with pytest.raises(CqlWriteRefused):
        assert_cql_read_only(cql)


def test_write_word_inside_a_string_literal_is_allowed() -> None:
    assert assert_cql_read_only("SELECT * FROM t WHERE status = 'delete me'")


def test_coerce_key_by_cql_type() -> None:
    assert coerce_key("int", "42") == 42
    assert coerce_key("uuid", "9e1a0000-7c1d-4e2a-9b3f-000100000000") == uuid.UUID("9e1a0000-7c1d-4e2a-9b3f-000100000000")
    assert coerce_key("timestamp", "2026-11-01T00:00:00Z").tzinfo is not None
    assert coerce_key("text", 5) == "5"
    with pytest.raises(ValueError):
        coerce_key("int", None)


def test_plain_values() -> None:
    assert plain(decimal.Decimal("12.50")) == 12.5
    assert plain(decimal.Decimal("3")) == 3
    assert plain(dt.datetime(2026, 1, 1)) == "2026-01-01T00:00:00+00:00"
    assert plain(["a", ("b",)]) == ["a", ["b"]]
    assert plain({"k": uuid.UUID(int=1)}) == {"k": "00000000-0000-0000-0000-000000000001"}


def test_keyspace_must_be_an_identifier() -> None:
    with pytest.raises(ValueError):
        CassandraConnector({"keyspace": "shop; DROP"})


async def test_read_rows_refuses_sort() -> None:
    with pytest.raises(ValueError, match="clustering"):
        await CassandraConnector({"keyspace": "shop"}).read_rows("orders_by_customer", 10, order_by="status")


live = pytest.mark.skipif(os.environ.get("DATALIC_INTEGRATION") != "1", reason="needs the seeded Cassandra fixture")


@live
async def test_live_partition_read() -> None:
    c = CassandraConnector({"host": os.environ.get("CASSANDRA_HOST", "127.0.0.1"), "port": int(os.environ.get("CASSANDRA_PORT", 59042)), "keyspace": "shop"})
    try:
        assert [t["name"] for t in await c.list_tables()] == ["orders_by_customer"]
        cols = {col.name: col.native_type for col in (await c.describe_table("orders_by_customer")).columns}
        assert cols["customer_id"] == "int · partition key" and cols["order_ts"].endswith("clustering DESC")
        r = await c.read_partition("orders_by_customer", "1", limit=50)
        assert r.rows and all(x["customer_id"] == 1 for x in r.rows)
        ts = [x["order_ts"] for x in r.rows]
        assert ts == sorted(ts, reverse=True)
        asc = await c.read_partition("orders_by_customer", 1, desc=False)
        assert [x["order_ts"] for x in asc.rows] == sorted(ts)
        keys = await c.partition_keys("orders_by_customer", limit=5)
        assert len(keys) == 5 and all(k["rows"] > 0 for k in keys)
        assert "PRIMARY KEY" in [i.name for i in await c.get_indexes("orders_by_customer")]
        assert "CREATE TABLE shop.orders_by_customer" in await c.get_ddl("orders_by_customer")
        with pytest.raises(CqlWriteRefused):
            await c.execute("DELETE FROM shop.orders_by_customer WHERE customer_id = 1")
    finally:
        await c.disconnect()
