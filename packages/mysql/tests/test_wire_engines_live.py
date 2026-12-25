"""Live checks for the MySQL-wire engines against real servers.

Opt-in per engine: set ``<ENGINE>_TEST_PORT`` (``TIDB_TEST_PORT``,
``STARROCKS_TEST_PORT``, ``DORIS_TEST_PORT``) to the host port of a running
server seeded by that wrapper's ``examples/seed.py`` (database ``shop``,
table ``orders``). Each engine's tests skip when its variable is unset, so
the suite stays green without Docker. Optional ``<ENGINE>_TEST_HOST``
(127.0.0.1), ``<ENGINE>_TEST_USER`` (root), ``<ENGINE>_TEST_PASSWORD`` ("").
"""

import asyncio
import os

import pytest

from datalic_db_core import SupportsRunningQueries, SupportsSlowQueries
from datalic_mysql import DorisConnector, StarRocksConnector, TiDBConnector

LIVE = [
    ("TIDB", TiDBConnector, "TiDB "),
    ("STARROCKS", StarRocksConnector, "StarRocks "),
    ("DORIS", DorisConnector, "Apache Doris "),
]


def _params():
    out = []
    for prefix, cls, label in LIVE:
        mark = pytest.mark.skipif(
            not os.environ.get(f"{prefix}_TEST_PORT"),
            reason=f"set {prefix}_TEST_PORT to run the live {cls.database_type} checks",
        )
        out.append(pytest.param(prefix, cls, label, marks=mark, id=cls.database_type))
    return out


def _config(prefix: str) -> dict:
    return {
        "host": os.environ.get(f"{prefix}_TEST_HOST", "127.0.0.1"),
        "port": int(os.environ[f"{prefix}_TEST_PORT"]),
        "user": os.environ.get(f"{prefix}_TEST_USER", "root"),
        "password": os.environ.get(f"{prefix}_TEST_PASSWORD", ""),
        "database": "shop",
        "min_pool_size": 1,
        "max_pool_size": 2,
    }


@pytest.mark.parametrize("prefix,cls,label", _params())
def test_live_engine_end_to_end(prefix, cls, label):
    async def run() -> None:
        conn = cls(_config(prefix))
        await conn.connect()
        try:
            assert (await conn.get_version()).startswith(label)
            names = [t["name"] for t in await conn.list_tables()]
            assert "orders" in names
            schema = await conn.describe_table("orders")
            assert {c.name for c in schema.columns} >= {"customer", "amount"}

            result = await conn.execute(
                "SELECT customer, SUM(amount) AS total FROM orders "
                "GROUP BY customer ORDER BY total DESC"
            )
            assert result.database_type == cls.database_type
            assert result.row_count == 3
            assert result.rows[0]["customer"] == "Chen"

            page = await conn.execute(
                "SELECT customer FROM orders", order_by="customer", offset=1, max_rows=2,
            )
            assert [r["customer"] for r in page.rows] == ["Alice", "Bob"]
            assert await conn.count_query("SELECT * FROM orders") == 4

            plan = await conn.explain("SELECT * FROM orders WHERE amount > 50")
            assert plan.plan_text

            with pytest.raises(ValueError):
                await conn.execute("DELETE FROM orders")

            stats = await conn.get_database_stats()
            assert stats.version.startswith(label)

            if isinstance(conn, SupportsRunningQueries):
                await conn.get_running_queries()
            assert not isinstance(conn, SupportsSlowQueries)
        finally:
            await conn.disconnect()

    asyncio.run(run())
