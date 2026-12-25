"""Integration tests for the mariadb connector key against a real server.

Opt-in: set MARIADB_TEST_PORT to the host port of a running MariaDB
server (the suite stays green without Docker when the variable is
unset). Start one with:

    docker run -d --name p7-a1-mariadb \
      -e MARIADB_ROOT_PASSWORD=datalic_test \
      -e MARIADB_DATABASE=datalic_test \
      -p 13307:3306 mariadb:11

    MARIADB_TEST_PORT=13307 .venv/bin/python -m pytest \
      tests/test_mariadb_integration.py -q

Optional overrides: MARIADB_TEST_HOST (127.0.0.1), MARIADB_TEST_USER
(root), MARIADB_TEST_PASSWORD (datalic_test), MARIADB_TEST_DB
(datalic_test).
"""

import asyncio
import os

import pytest

from datalic_mysql import MariaDBConnector
from datalic_mysql.connector import SERVER_FLAVOR_MARIADB

pytestmark = pytest.mark.skipif(
    not os.environ.get("MARIADB_TEST_PORT"),
    reason="set MARIADB_TEST_PORT to run MariaDB integration tests",
)


def _config():
    return {
        "host": os.environ.get("MARIADB_TEST_HOST", "127.0.0.1"),
        "port": int(os.environ["MARIADB_TEST_PORT"]),
        "user": os.environ.get("MARIADB_TEST_USER", "root"),
        "password": os.environ.get("MARIADB_TEST_PASSWORD", "datalic_test"),
        "database": os.environ.get("MARIADB_TEST_DB", "datalic_test"),
    }


async def _seed(config):
    """Create and fill the sample table with a raw driver connection.

    Seeding bypasses the connector on purpose: the connector's
    execute() path is read-only by design and must refuse these writes
    (that refusal is itself asserted below).
    """
    import aiomysql

    conn = await aiomysql.connect(
        host=config["host"], port=config["port"], user=config["user"],
        password=config["password"], db=config["database"], autocommit=True,
    )
    try:
        cur = await conn.cursor()
        await cur.execute("DROP TABLE IF EXISTS p7a1_orders")
        await cur.execute(
            "CREATE TABLE p7a1_orders ("
            " id INT PRIMARY KEY AUTO_INCREMENT,"
            " item VARCHAR(100) NOT NULL,"
            " qty INT NOT NULL,"
            " meta JSON)"
        )
        await cur.execute(
            "INSERT INTO p7a1_orders (item, qty, meta) VALUES"
            " ('widget', 3, '{\"color\": \"red\"}'),"
            " ('gadget', 5, '{\"color\": \"blue\"}')"
        )
        await cur.close()
    finally:
        conn.close()


async def _run_full_flow():
    config = _config()
    await _seed(config)

    conn = MariaDBConnector(config)
    await conn.connect()
    try:
        # Connection + flavor
        assert await conn.test_connection() is True
        assert await conn.get_server_flavor() == SERVER_FLAVOR_MARIADB
        version = await conn.get_version()
        assert version.startswith("MariaDB ")

        # list_tables
        tables = await conn.list_tables()
        names = [t["name"] for t in tables]
        assert "p7a1_orders" in names
        entry = next(t for t in tables if t["name"] == "p7a1_orders")
        assert entry["fully_qualified"].endswith("`.`p7a1_orders`")

        # describe_table
        schema = await conn.describe_table("p7a1_orders")
        assert schema.database_type == "mariadb"
        col_names = [c.name for c in schema.columns]
        assert col_names == ["id", "item", "qty", "meta"]
        id_col = schema.columns[0]
        assert id_col.primary_key is True

        # execute — normalized QueryResponse
        resp = await conn.execute(
            "SELECT item, qty FROM p7a1_orders ORDER BY id"
        )
        assert resp.database_type == "mariadb"
        assert resp.row_count == 2
        assert resp.rows[0] == {"item": "widget", "qty": 3}
        assert resp.truncated is False

        # JSON function spelling shared by both flavors works live
        resp = await conn.execute(
            "SELECT JSON_EXTRACT(meta, '$.color') AS color "
            "FROM p7a1_orders ORDER BY id"
        )
        assert resp.row_count == 2

        # explain analyze — flavor-gated to ANALYZE FORMAT=JSON
        plan = await conn.explain(
            "SELECT * FROM p7a1_orders WHERE qty > 1", analyze=True
        )
        assert plan.plan_json is not None

        # read-only refusal, exactly like MySQL
        with pytest.raises(ValueError, match="Read-only mode"):
            await conn.execute("DELETE FROM p7a1_orders")
        with pytest.raises(ValueError, match="Read-only mode"):
            await conn.execute("UPDATE p7a1_orders SET qty = 0")
    finally:
        await conn.disconnect()


def test_mariadb_full_flow():
    """Connect, list, describe, query, explain, and refuse writes
    against a live mariadb:11 server through the mariadb connector key."""
    asyncio.run(_run_full_flow())
