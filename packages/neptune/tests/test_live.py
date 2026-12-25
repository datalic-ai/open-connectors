"""Live Gremlin tests against TinkerPop Gremlin Server (examples/).

Neptune has no local image; Gremlin Server speaks the same HTTP Gremlin
protocol (POST /gremlin, typed GraphSON v3), so the connector's Gremlin
path is exercised end to end. openCypher is covered by unit tests only.

Run: DATALIC_INTEGRATION=1 DATALIC_NEPTUNE_URL=http://localhost:18182 pytest tests/test_live.py
"""

from __future__ import annotations

import os

import pytest

from datalic_db_core.read_guard import ReadOnlyQueryError
from datalic_neptune import NeptuneConnector

pytestmark = pytest.mark.skipif(
    os.environ.get("DATALIC_INTEGRATION") != "1" or not os.environ.get("DATALIC_NEPTUNE_URL"),
    reason="live Gremlin endpoint not configured (DATALIC_INTEGRATION=1 + DATALIC_NEPTUNE_URL)",
)


@pytest.fixture
async def conn():
    c = NeptuneConnector({
        "endpoint": os.environ.get("DATALIC_NEPTUNE_URL", ""),
        "language": os.environ.get("DATALIC_NEPTUNE_LANGUAGE", "gremlin"),
    })
    await c.connect()
    yield c
    await c.disconnect()


async def test_connection_and_catalog(conn: NeptuneConnector) -> None:
    assert await conn.test_connection() is True
    tables = [t["fully_qualified"] for t in await conn.list_tables()]
    assert tables == ["node:city", "node:person", "edge:knows", "edge:lives_in"]
    schema = await conn.describe_table("node:person")
    assert [c.name for c in schema.columns][:1] == ["id"]
    assert {"name", "age", "team"} <= {c.name for c in schema.columns}
    assert schema.row_count == 6
    edge = await conn.describe_table("knows", schema="edge")
    assert [c.name for c in edge.columns] == ["id", "outV", "inV", "since"]


async def test_execute_reads(conn: NeptuneConnector) -> None:
    res = await conn.execute(
        "g.V().hasLabel('person').group().by('team').by(count())")
    assert res.rows == [{"blue": 3, "red": 3}]
    res = await conn.execute(
        "g.V().hasLabel('person').project('name', 'deg').by('name').by(__.both().count())",
        max_rows=2, order_by="name", order_dir="desc", offset=1)
    assert [r["name"] for r in res.rows] == ["Ed", "Di"] and res.truncated is True
    res = await conn.execute({"language": "gremlin",
                              "query": "g.V('p1').out('knows').values('name')"})
    assert sorted(r["value"] for r in res.rows) == ["Bo", "Di"]


async def test_sample_read_count(conn: NeptuneConnector) -> None:
    assert (await conn.sample("person", limit=3)).row_count == 3
    page = await conn.read_rows("person", limit=2, offset=1)
    assert [r["id"] for r in page.rows] == ["p2", "p3"]
    assert await conn.count_rows("person") == 6
    assert await conn.count_rows("edge:knows") == 3


async def test_analyze_column(conn: NeptuneConnector) -> None:
    num = await conn.analyze_column("person", "age")
    assert num["row_count"] == 6 and num["non_null_count"] == 5 and num["null_count"] == 1
    assert num["inferred_type"] == "numeric" and num["min"] == 25 and num["max"] == 41
    assert num["mean"] == pytest.approx(32.8) and num["stddev"] is not None
    txt = await conn.analyze_column("person", "team", where_clause=".has('age', gt(26))")
    assert txt["inferred_type"] == "string" and txt["row_count"] == 4
    assert {t["value"] for t in txt["top_values"]} == {"blue", "red"}


async def test_stats(conn: NeptuneConnector) -> None:
    stats = await conn.get_database_stats()
    assert stats.extra["nodes"] == 7 and stats.extra["edges"] == 4 and stats.table_count == 4
    assert (await conn.get_table_stats("person")).row_count == 6


async def test_write_refused_before_server(conn: NeptuneConnector) -> None:
    with pytest.raises(ReadOnlyQueryError):
        await conn.execute("g.V().drop()")
    with pytest.raises(ReadOnlyQueryError):
        await conn.execute("g.addV('person').property('name', 'x')")
    assert await conn.count_rows("person") == 6
