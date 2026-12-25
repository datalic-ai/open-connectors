"""Connector behaviour against a recording fake of LanceDB's async API."""

from __future__ import annotations

import inspect

import pyarrow as pa
import pytest
from datalic_db_core.read_only import ReadOnlyViolationError

from datalic_db_core import ANALYZE_COLUMN_PARAMS, DatabaseConnector, SupportsVectorSearch
from datalic_lancedb import LanceDBConnector
from datalic_lancedb.connector import arrow_type, profile_array
from tests.fakes import FakeDB
from tests.sample_data import DIM, PRODUCTS, embed


@pytest.fixture
def db():
    return FakeDB()


@pytest.fixture
def conn(db):
    return LanceDBConnector({"uri": "/tmp/unused"}, db=db)


def test_protocols():
    c = LanceDBConnector({})
    assert isinstance(c, DatabaseConnector) and isinstance(c, SupportsVectorSearch)
    params = inspect.signature(LanceDBConnector.analyze_column).parameters
    assert all(p in params for p in ANALYZE_COLUMN_PARAMS)


async def test_connect_needs_uri():
    with pytest.raises(ValueError, match="uri"):
        await LanceDBConnector({}).connect()


def test_arrow_type_mapping():
    assert arrow_type(pa.list_(pa.float32(), DIM)) == (f"vector({DIM}, float)", "array")
    assert arrow_type(pa.list_(pa.string()))[1] == "array"
    assert arrow_type(pa.int64())[1] == "integer"
    assert arrow_type(pa.float64())[1] == "float"
    assert arrow_type(pa.bool_())[1] == "boolean"
    assert arrow_type(pa.large_string())[1] == "string"
    assert arrow_type(pa.timestamp("us"))[1] == "datetime"
    assert arrow_type(pa.date32())[1] == "date"


async def test_list_and_describe(conn):
    assert [t["name"] for t in await conn.list_tables()] == ["products"]
    schema = await conn.describe_table("products")
    cols = {c.name: c for c in schema.columns}
    assert cols["vector"].native_type == f"vector({DIM}, float)"
    assert "IVF_PQ" in cols["vector"].description
    assert cols["price"].data_type == "float" and schema.row_count == len(PRODUCTS)


async def test_scan(conn, db):
    resp = await conn.execute({"op": "scan", "table": "products", "where": "price < 200",
                               "select": ["id", "price"]}, max_rows=3, offset=2)
    calls = db.tables["products"].queries[-1].calls
    assert calls == [("where", "price < 200"), ("select", ["id", "price"]), ("limit", 3),
                     ("offset", 2)]
    assert resp.columns == ["id", "price"] and resp.row_count == 3 and resp.truncated
    assert db.tables["products"].count_filters[-1] == "price < 200"


async def test_scan_drops_vectors_unless_asked(conn):
    resp = await conn.execute({"op": "scan", "table": "products", "limit": 1})
    assert "vector" not in resp.columns
    resp = await conn.execute({"op": "scan", "table": "products", "limit": 1,
                               "with_vectors": True})
    assert len(resp.rows[0]["vector"]) == DIM


async def test_count(conn):
    resp = await conn.execute({"op": "count", "table": "products", "where": "in_stock"})
    assert resp.rows == [{"count": len(PRODUCTS)}]


async def test_order_by_is_refused(conn):
    with pytest.raises(ValueError, match="ORDER BY"):
        await conn.execute({"op": "scan", "table": "products"}, order_by="price")


async def test_refused_query_touches_nothing(conn, db):
    with pytest.raises(ReadOnlyViolationError):
        await conn.execute({"op": "delete", "table": "products", "where": "true"})
    with pytest.raises(ValueError, match="embed_text"):
        await conn.execute({"op": "search", "table": "products", "embed_text": "x"})
    assert db.tables["products"].queries == []


async def test_vector_search(conn, db):
    c = LanceDBConnector({"uri": "x", "vector_column": "vector", "metric": "cosine"}, db=db)
    vec = embed("ultralight tent")
    resp = await c.vector_search("products", vec, top_k=4,
                                 filter={"in_stock": True, "price": {"$lt": 400}})
    calls = dict(db.tables["products"].queries[-1].calls)
    assert calls["nearest_to"] == vec and calls["column"] == "vector"
    assert calls["distance_type"] == "cosine" and calls["limit"] == 4
    assert calls["where"] == "in_stock = TRUE AND price < 400"
    row = resp.rows[0]
    assert row["score_kind"] == "distance" and "_score" in row and "vector" not in row
    with pytest.raises(ValueError):
        await c.vector_search("products", [True])


def test_profile_array():
    arr = pa.array([1.0, 2.0, 2.0, None])
    env = profile_array(arr, pa.float64(), top_n=2, total=4)
    assert env["null_count"] == 1 and env["distinct_count"] == 2
    assert env["min"] == 1.0 and env["max"] == 2.0 and env["mean"] == pytest.approx(5 / 3)
    assert env["top_values"][0] == {"value": 2.0, "count": 2}
    tags = profile_array(pa.array([["a", "b"], ["a"], None]), pa.list_(pa.string()),
                         top_n=5, total=3)
    assert tags["top_values"][0] == {"value": "a", "count": 2} and tags["null_count"] == 1


async def test_analyze_column(conn, db):
    env = await conn.analyze_column("products", "brand", top_n=2, where_clause="price > 0",
                                    schema=None)
    calls = db.tables["products"].queries[-1].calls
    assert ("where", "price > 0") in calls and ("select", ["brand"]) in calls
    assert env["distinct_count"] == 6 and len(env["top_values"]) == 2
    with pytest.raises(ValueError, match="vector"):
        await conn.analyze_column("products", "vector")
    with pytest.raises(ReadOnlyViolationError):
        await conn.analyze_column("products", "brand", where_clause="1=1; DROP TABLE x")


async def test_metadata(conn):
    stats = await conn.get_database_stats()
    assert stats.table_count == 1 and stats.extra["rows"] == len(PRODUCTS)
    assert (await conn.get_table_stats("products")).extra["version"] == 3
    assert (await conn.sample("products", 2)).row_count == 2
    assert (await conn.get_version()).startswith("LanceDB ")
