"""Live tests against a real Amazon Neptune cluster (openCypher, IAM SigV4).

Opt-in: DATALIC_LIVE_NEPTUNE=1 plus
  DATALIC_NEPTUNE_ENDPOINT   https://<cluster-endpoint>:8182
  DATALIC_NEPTUNE_REGION     e.g. eu-west-1
  AWS credentials of a READ-ONLY principal in the standard env vars
  (AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY) — the connector signs with them.

The cluster must hold the graph examples/seed_cloud.py writes
(city 8, customer 30, product 12; LIVES_IN 30, PURCHASED 60, KNOWS 20).

Network: Neptune's public endpoint listens on the cluster port (1150-65535,
default 8182) with TLS. Networks that only let TLS out on 443 cannot reach it;
run these from a network that allows the cluster port.
"""

from __future__ import annotations

import os

import pytest

from datalic_db_core.read_guard import ReadOnlyQueryError
from datalic_neptune import NeptuneConnector
from datalic_neptune.connector import NeptuneQueryError

ENDPOINT = os.environ.get("DATALIC_NEPTUNE_ENDPOINT", "")
pytestmark = pytest.mark.skipif(
    os.environ.get("DATALIC_LIVE_NEPTUNE") != "1" or not ENDPOINT,
    reason="live Neptune not configured (DATALIC_LIVE_NEPTUNE=1 + DATALIC_NEPTUNE_ENDPOINT)",
)


@pytest.fixture
async def conn():
    c = NeptuneConnector({
        "endpoint": ENDPOINT, "language": "opencypher", "iam_auth": True,
        "region": os.environ.get("DATALIC_NEPTUNE_REGION", "eu-west-1"),
    })
    await c.connect()
    yield c
    await c.disconnect()


async def test_connect_and_catalog(conn: NeptuneConnector) -> None:
    assert await conn.test_connection() is True
    assert (await conn.get_version()).startswith("Neptune ")
    tables = {t["fully_qualified"] for t in await conn.list_tables()}
    assert {"node:City", "node:Customer", "node:Product",
            "edge:KNOWS", "edge:LIVES_IN", "edge:PURCHASED"} <= tables
    schema = await conn.describe_table("node:Customer")
    names = [c.name for c in schema.columns]
    assert names[0] == "id" and {"name", "age", "segment", "signup_year"} <= set(names)
    assert schema.row_count == 30
    edge = await conn.describe_table("edge:PURCHASED")
    assert [c.name for c in edge.columns][:3] == ["id", "outV", "inV"]
    assert {"quantity", "amount", "ordered_at"} <= {c.name for c in edge.columns}


async def test_counts_and_stats(conn: NeptuneConnector) -> None:
    assert await conn.count_rows("node:City") == 8
    assert await conn.count_rows("edge:PURCHASED") == 60
    stats = await conn.get_database_stats()
    assert stats.extra["nodes"] >= 50 and stats.extra["edges"] >= 110


async def test_ordered_paged_reads(conn: NeptuneConnector) -> None:
    page = await conn.read_rows("node:Customer", limit=3, offset=2)
    assert [r["id"] for r in page.rows] == ["cust-03", "cust-04", "cust-05"]
    by_price = await conn.read_rows("node:Product", limit=2, order_by="price", order_dir="desc")
    assert [r["name"] for r in by_price.rows] == ["Laptop 16", "Laptop 14"]

    res = await conn.execute(
        "MATCH (c:Customer)-[p:PURCHASED]->(:Product) "
        "RETURN c.segment AS segment, sum(p.amount) AS revenue, count(p) AS orders",
        order_by="revenue", order_dir="desc",
    )
    assert sum(r["orders"] for r in res.rows) == 60
    revenues = [r["revenue"] for r in res.rows]
    assert revenues == sorted(revenues, reverse=True)

    capped = await conn.execute(
        "MATCH (c:Customer) RETURN c.name AS name ORDER BY name", max_rows=5)
    assert capped.row_count == 5 and capped.truncated is True
    assert capped.rows[0]["name"] == "Customer 01"


async def test_analyze_column(conn: NeptuneConnector) -> None:
    env = await conn.analyze_column("node:Customer", "age")
    assert env["row_count"] == 30 and env["non_null_count"] == 27 and env["null_count"] == 3
    assert env["inferred_type"] == "numeric" and env["mean"] is not None
    seg = await conn.analyze_column("node:Customer", "segment")
    assert seg["distinct_count"] == 3 and sum(t["count"] for t in seg["top_values"]) == 30


async def test_writes_refused_before_the_service(conn: NeptuneConnector) -> None:
    for q in ("MATCH (n) DETACH DELETE n",
              "CREATE (n:Customer {name: 'x'})",
              "MATCH (c:Customer) SET c.age = 0 RETURN c",
              "MERGE (n:City {name: 'x'})"):
        with pytest.raises(ReadOnlyQueryError):
            await conn.execute(q)
    with pytest.raises(ReadOnlyQueryError):
        await conn.execute({"language": "gremlin", "query": "g.V().drop()"})
    assert await conn.count_rows("node:Customer") == 30


async def test_read_only_principal_cannot_write_even_unguarded(conn: NeptuneConnector) -> None:
    """Defense in depth: the test principal's IAM policy has no write action,
    so a write that bypassed the guard is still refused by the service."""
    with pytest.raises(NeptuneQueryError):
        await conn._cypher("CREATE (n:Probe {x: 1}) RETURN n")
    assert await conn.count_rows("node:Customer") == 30
