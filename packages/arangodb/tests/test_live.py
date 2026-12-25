"""Live tests against the seeded docker-compose ArangoDB (examples/).

Run: DATALIC_INTEGRATION=1 DATALIC_ARANGODB_URL=http://localhost:18529 pytest tests/test_live.py
Credentials default to the example's reader user (datalic_reader / reader-pw).
"""

from __future__ import annotations

import os

import pytest

from datalic_arangodb import ArangoDBConnector
from datalic_db_core.read_guard import ReadOnlyQueryError

pytestmark = pytest.mark.skipif(
    os.environ.get("DATALIC_INTEGRATION") != "1" or not os.environ.get("DATALIC_ARANGODB_URL"),
    reason="live ArangoDB not configured (DATALIC_INTEGRATION=1 + DATALIC_ARANGODB_URL)",
)


@pytest.fixture
async def conn():
    c = ArangoDBConnector({
        "url": os.environ.get("DATALIC_ARANGODB_URL", ""),
        "database": os.environ.get("DATALIC_ARANGODB_DATABASE", "datalic_demo"),
        "username": os.environ.get("DATALIC_ARANGODB_USER", "datalic_reader"),
        "password": os.environ.get("DATALIC_ARANGODB_PASSWORD", "reader-pw"),
    })
    await c.connect()
    yield c
    await c.disconnect()


async def test_connection_and_catalog(conn: ArangoDBConnector) -> None:
    assert await conn.test_connection() is True
    tables = {t["name"]: t["type"] for t in await conn.list_tables()}
    assert tables["people"] == "document" and tables["knows"] == "edge"
    assert [g["name"] for g in await conn.list_graphs()] == ["social"]
    schema = await conn.describe_table("people")
    names = [c.name for c in schema.columns]
    assert names[0] == "_key" and "age" in names and "address.city" in names
    assert schema.row_count == 6


async def test_execute_reads(conn: ArangoDBConnector) -> None:
    res = await conn.execute(
        "FOR p IN people COLLECT team = p.team AGGREGATE n = COUNT(1) SORT team RETURN {team, n}"
    )
    assert res.rows == [{"team": "blue", "n": 3}, {"team": "red", "n": 3}]
    res = await conn.execute(
        {"query": "FOR v IN 1..2 OUTBOUND @s GRAPH 'social' RETURN DISTINCT v.name",
         "bindVars": {"s": "people/p1"}})
    assert res.row_count >= 1
    paged = await conn.execute("FOR p IN people RETURN {name: p.name, age: p.age}",
                               max_rows=2, order_by="age", order_dir="desc", offset=1)
    assert paged.row_count == 2 and paged.truncated is True
    assert await conn.count_query("FOR p IN people FILTER p.age > 30 RETURN p") >= 1


async def test_sample_read_count(conn: ArangoDBConnector) -> None:
    assert (await conn.sample("people", limit=3)).row_count == 3
    page = await conn.read_rows("people", limit=2, offset=2, order_by="age")
    assert page.row_count == 2
    assert await conn.count_rows("people") == 6


async def test_analyze_column(conn: ArangoDBConnector) -> None:
    num = await conn.analyze_column("people", "age")
    assert num["row_count"] == 6 and num["inferred_type"] == "numeric"
    assert num["min"] is not None and num["mean"] is not None and num["stddev"] is not None
    txt = await conn.analyze_column("people", "team", where_clause="d.team != null")
    assert txt["inferred_type"] == "string" and txt["distinct_count"] == 2
    nested = await conn.analyze_column("people", "address.city")
    assert nested["null_count"] >= 1


async def test_stats(conn: ArangoDBConnector) -> None:
    stats = await conn.get_database_stats()
    assert stats.table_count == 2 and stats.version.startswith("ArangoDB")
    assert (await conn.get_table_stats("people")).row_count == 6
    assert await conn.get_indexes("people")
    assert (await conn.explain("FOR p IN people RETURN p")).plan_json


async def test_write_refused_before_server(conn: ArangoDBConnector) -> None:
    with pytest.raises(ReadOnlyQueryError):
        await conn.execute("FOR p IN people REMOVE p IN people")
    assert await conn.count_rows("people") == 6
