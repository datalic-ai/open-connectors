"""Fills the databases of docker-compose.yml, plus shop.db and shop.duckdb here, with the same four orders.

Uses each database's own client, never a connector: the connectors only read.
"""
from __future__ import annotations

import asyncio
import sqlite3
import sys
import time
from collections.abc import Awaitable, Callable
from pathlib import Path

ORDERS = [(1, "Ana", 40.0), (2, "Ben", 15.5), (3, "Ana", 60.0), (4, "Chi", 22.25)]
TABLE = "CREATE TABLE orders (id INTEGER PRIMARY KEY, customer VARCHAR(50) NOT NULL, amount DOUBLE PRECISION NOT NULL)"
VALUES = ", ".join(f"({i}, '{c}', {a})" for i, c, a in ORDERS)
LOGIN = {"host": "127.0.0.1", "user": "demo", "password": "demo-only"}
ROOT = Path.cwd()


async def postgresql() -> None:
    import asyncpg
    db = await asyncpg.connect(port=25432, database="shop", **LOGIN)
    try:
        await db.execute(f"DROP TABLE IF EXISTS orders; {TABLE}; INSERT INTO orders VALUES {VALUES}")
    finally:
        await db.close()


async def _mysql(port: int) -> None:
    import aiomysql
    db = await aiomysql.connect(port=port, db="shop", autocommit=True, **LOGIN)
    try:
        async with db.cursor() as cur:
            for sql in ("DROP TABLE IF EXISTS orders", TABLE, f"INSERT INTO orders VALUES {VALUES}"):
                await cur.execute(sql)
    finally:
        db.close()


async def mysql() -> None:
    await _mysql(23306)


async def mariadb() -> None:
    await _mysql(23307)


async def mongodb() -> None:
    from motor.motor_asyncio import AsyncIOMotorClient
    client = AsyncIOMotorClient("mongodb://127.0.0.1:27018", serverSelectionTimeoutMS=2000)
    await client.drop_database("shop")
    await client.shop.orders.insert_many([{"_id": i, "customer": c, "amount": a} for i, c, a in ORDERS])
    client.close()


async def redis() -> None:
    from redis.asyncio import Redis
    async with Redis(port=26379) as db:
        await db.flushall()
        for i, c, a in ORDERS:
            await db.hset(f"order:{i}", mapping={"customer": c, "amount": a})


async def elasticsearch() -> None:
    from elasticsearch import AsyncElasticsearch
    async with AsyncElasticsearch("http://127.0.0.1:29200") as db:
        await db.options(ignore_status=404).indices.delete(index="orders")
        await db.indices.create(index="orders", settings={"number_of_replicas": 0}, mappings={"properties": {
            "customer": {"type": "keyword"}, "amount": {"type": "double"}}})
        for i, c, a in ORDERS:
            await db.index(index="orders", id=str(i), document={"customer": c, "amount": a}, refresh=True)


async def clickhouse() -> None:
    await asyncio.to_thread(_clickhouse)


def _clickhouse() -> None:
    from clickhouse_driver import Client
    db = Client(port=29000, database="shop", connect_timeout=5, send_receive_timeout=10, **LOGIN)
    db.execute("DROP TABLE IF EXISTS orders SYNC")
    db.execute("CREATE TABLE orders (id Int32, customer String, amount Float64) ENGINE = MergeTree ORDER BY id")
    db.execute("INSERT INTO orders VALUES", ORDERS)
    db.disconnect()


async def neo4j() -> None:
    from neo4j import AsyncGraphDatabase
    async with AsyncGraphDatabase.driver("bolt://127.0.0.1:27687", auth=("neo4j", "demo-only")) as db:
        await db.execute_query("MATCH (n) DETACH DELETE n")
        await db.execute_query("UNWIND $rows AS r MERGE (c:Customer {name: r[1]}) "
                               "CREATE (c)-[:PLACED]->(:Order {id: r[0], amount: r[2]})", rows=[list(o) for o in ORDERS])


async def sqlite() -> None:
    (ROOT / "shop.db").unlink(missing_ok=True)
    db = sqlite3.connect(ROOT / "shop.db")
    db.execute(TABLE)
    db.executemany("INSERT INTO orders VALUES (?, ?, ?)", ORDERS)
    db.commit()
    db.close()


async def duckdb() -> None:
    import duckdb as client
    (ROOT / "shop.duckdb").unlink(missing_ok=True)
    with client.connect(str(ROOT / "shop.duckdb")) as db:
        db.execute(TABLE)
        db.executemany("INSERT INTO orders VALUES (?, ?, ?)", ORDERS)


SEEDS: dict[str, Callable[[], Awaitable[None]]] = {
    f.__name__: f for f in (postgresql, mysql, mariadb, mongodb, redis, elasticsearch, clickhouse, neo4j, sqlite, duckdb)}


async def fill(name: str, wait: float = 120) -> None:
    """Fills one database, waiting for it to start."""
    end = time.monotonic() + wait
    while True:
        try:
            await asyncio.wait_for(SEEDS[name](), 15)  # a starting server may accept a connection and never answer
            print(f"{name}: ready")
            return
        except Exception as error:  # noqa: BLE001 - any client's "not up yet" error; reported when time runs out
            if time.monotonic() > end:
                raise RuntimeError(f"{name} could not be filled: {error!r}") from error
            await asyncio.sleep(2)


async def main(names: list[str]) -> None:
    await asyncio.gather(*(fill(n) for n in names or SEEDS))


if __name__ == "__main__":
    asyncio.run(main(sys.argv[1:]))
