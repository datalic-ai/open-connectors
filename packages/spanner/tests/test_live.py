"""Live tests against the Cloud Spanner emulator (opt-in).

Run only when ``DATALIC_INTEGRATION=1``. ``SPANNER_LIVE_EMULATOR`` is the
emulator's gRPC address (default ``localhost:9010``; start it with
``docker run -p 9010:9010 gcr.io/cloud-spanner-emulator/emulator``).

The emulator has no data at start: the fixture creates an instance and two
databases (one GoogleSQL, one PostgreSQL interface) through a SEPARATE admin
client and seeds them. The connector under test never writes, and the test
proves it refuses to.
"""

from __future__ import annotations

import os

import pytest

pytestmark = [
    pytest.mark.live,
    pytest.mark.skipif(os.environ.get("DATALIC_INTEGRATION") != "1",
                       reason="live Spanner emulator test; set DATALIC_INTEGRATION=1"),
]

EMULATOR = os.environ.get("SPANNER_LIVE_EMULATOR", "localhost:9010")
PROJECT, INSTANCE = "datalic-live", "datalic-live"

GOOGLESQL_DDL = [
    "CREATE TABLE customers (id INT64 NOT NULL, name STRING(100), region STRING(10)) PRIMARY KEY (id)",
    "CREATE TABLE orders (id INT64 NOT NULL, customer_id INT64, amount NUMERIC, status STRING(20), "
    "CONSTRAINT fk_orders_customer FOREIGN KEY (customer_id) REFERENCES customers (id)) PRIMARY KEY (id)",
    "CREATE VIEW big_orders SQL SECURITY INVOKER AS SELECT o.id, o.amount FROM orders AS o WHERE o.amount > 15",
]
PG_DDL = [
    "CREATE TABLE customers (id bigint NOT NULL PRIMARY KEY, name varchar(100), region varchar(10))",
]
CUSTOMERS = [(1, "Ada", "EU"), (2, "Grace", "US"), (3, "Alan", "EU")]
ORDERS = [(1, 1, "10.00", "paid"), (2, 2, "20.00", "paid"), (3, 1, None, "open"),
          (4, 3, "40.00", "paid"), (5, 1, "50.00", "refunded")]


@pytest.fixture(scope="module")
def seeded():
    from decimal import Decimal

    from google.auth.credentials import AnonymousCredentials
    from google.cloud import spanner
    from google.cloud.spanner_admin_database_v1.types import DatabaseDialect

    client = spanner.Client(project=PROJECT, credentials=AnonymousCredentials(),
                            client_options={"api_endpoint": EMULATOR}, disable_builtin_metrics=True)
    inst = client.instance(INSTANCE, configuration_name=f"projects/{PROJECT}/instanceConfigs/emulator-config",
                           display_name="datalic live", node_count=1)
    if not inst.exists():
        inst.create().result(120)
    gdb = inst.database("shop_gsql", ddl_statements=GOOGLESQL_DDL)
    if gdb.exists():
        gdb.drop()
    gdb.create().result(120)
    with gdb.batch() as b:
        b.insert("customers", ("id", "name", "region"), CUSTOMERS)
        b.insert("orders", ("id", "customer_id", "amount", "status"),
                 [(i, c, Decimal(a) if a else None, s) for i, c, a, s in ORDERS])
    pdb = inst.database("shop_pg", database_dialect=DatabaseDialect.POSTGRESQL)
    if pdb.exists():
        pdb.drop()
    pdb.create().result(120)
    pdb.update_ddl(PG_DDL).result(120)
    with pdb.batch() as b:
        b.insert("customers", ("id", "name", "region"), CUSTOMERS)
    yield
    gdb.drop()
    pdb.drop()


def _conn(database: str):
    from datalic_spanner import SpannerConnector

    return SpannerConnector({"project": PROJECT, "instance": INSTANCE, "database": database,
                             "emulator_host": EMULATOR})


async def test_googlesql_introspection_and_reads(seeded):
    c = _conn("shop_gsql")
    assert await c.test_connection()
    assert c.dialect == "googlesql"
    names = {t["name"]: t for t in await c.list_tables()}
    assert {"customers", "orders", "big_orders"} <= set(names)
    assert names["big_orders"]["table_type"] == "VIEW"
    assert names["orders"]["fully_qualified"] == "`orders`"
    desc = await c.describe_table("orders")
    cols = {col.name: col for col in desc.columns}
    assert cols["id"].primary_key and cols["amount"].data_type == "decimal"
    assert cols["customer_id"].foreign_key == "customers.id"
    res = await c.execute("SELECT status, COUNT(*) AS n FROM orders GROUP BY status ORDER BY status")
    assert [(r["status"], r["n"]) for r in res.rows] == [("open", 1), ("paid", 3), ("refunded", 1)]
    page = await c.read_rows("customers", limit=2, offset=1, order_by="id")
    assert [r["id"] for r in page.rows] == [2, 3]
    assert await c.count_rows("orders") == 5
    env = await c.analyze_column("orders", "amount")
    assert env["row_count"] == 5 and env["null_count"] == 1 and env["inferred_type"] == "numeric"
    await c.disconnect()


async def test_googlesql_refuses_writes(seeded):
    c = _conn("shop_gsql")
    for bad in ("DELETE FROM orders WHERE true", "UPDATE orders SET status = 'x' WHERE true",
                "INSERT INTO customers (id) VALUES (9)", "DROP TABLE orders",
                "SELECT GET_NEXT_SEQUENCE_VALUE(SEQUENCE s)"):
        with pytest.raises(PermissionError):
            await c.execute(bad)
    assert await c.count_rows("orders") == 5
    await c.disconnect()


async def test_postgresql_interface_database(seeded):
    c = _conn("shop_pg")
    assert await c.test_connection()
    assert c.dialect == "postgresql"
    assert "PostgreSQL" in c.authoring_guidance
    names = [t["name"] for t in await c.list_tables("public")]
    assert names == ["customers"]
    res = await c.execute('SELECT "region", COUNT(*) AS n FROM customers GROUP BY "region" ORDER BY "region"')
    assert [(r["region"], r["n"]) for r in res.rows] == [("EU", 2), ("US", 1)]
    with pytest.raises(PermissionError):
        await c.execute("DELETE FROM customers WHERE true")
    await c.disconnect()
