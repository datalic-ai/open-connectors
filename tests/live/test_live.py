"""Every connector against a real database: it reads the right data, and nothing sent through it changes that data.

    docker compose up -d && python tests/live/seed.py && pytest tests/live
"""
from __future__ import annotations

import os
import re
import subprocess
import sys
from pathlib import Path

import pytest

from datalic_db_core import ROW_WRITE_UPDATE, ConnectorRegistry, RowEdit

ROOT = Path(__file__).resolve().parents[2]
LOGIN = {"host": "127.0.0.1", "database": "shop", "user": "demo", "password": "demo-only"}
CONFIG = {
    "postgresql": {**LOGIN, "port": 25432},
    "mysql": {**LOGIN, "port": 23306},
    "mariadb": {**LOGIN, "port": 23307},
    "clickhouse": {**LOGIN, "port": 29000},
    "sqlite": {"path": str(ROOT / "shop.db"), "read_only": True},
    "duckdb": {"path": str(ROOT / "shop.duckdb"), "schema": "main", "read_only": True},
    "mongodb": {"uri": "mongodb://127.0.0.1:27018", "database": "shop"},
    "redis": {"host": "127.0.0.1", "port": 26379},
    "elasticsearch": {"host": "127.0.0.1", "port": 29200, "scheme": "http"},
    "neo4j": {"uri": "bolt://127.0.0.1:27687", "user": "neo4j", "password": "demo-only"},
}
SQL = ("postgresql", "mysql", "mariadb", "sqlite", "duckdb", "clickhouse")
TOTALS = {"Ana": 100.0, "Ben": 15.5, "Chi": 22.25}
TOTAL_QUERY: dict[str, object] = {
    **{k: "SELECT customer, SUM(amount) AS total FROM orders GROUP BY customer" for k in SQL},
    "mongodb": {"collection": "orders", "pipeline": [
        {"$group": {"_id": "$customer", "total": {"$sum": "$amount"}}},
        {"$project": {"_id": 0, "customer": "$_id", "total": 1}}]},
    "neo4j": "MATCH (c:Customer)-[:PLACED]->(o:Order) RETURN c.name AS customer, sum(o.amount) AS total",
}

SQL_WRITES = [
    "DELETE FROM orders", "UPDATE orders SET amount = 0", "INSERT INTO orders VALUES (9, 'Eve', 1)", "DROP TABLE orders",
    "TRUNCATE TABLE orders", "ALTER TABLE orders ADD COLUMN x INT", "CREATE TABLE evil (x INT)",
    "SELECT 1; DELETE FROM orders", "SELECT 1;\n-- comment\nDELETE FROM orders", "/* SELECT */ DELETE FROM orders",
    "CREATE TABLE evil AS SELECT * FROM orders",
]
WRITES: dict[str, list[object]] = {
    "postgresql": [*SQL_WRITES, "WITH d AS (DELETE FROM orders RETURNING *) SELECT * FROM d", "SELECT * INTO evil FROM orders",
                   "EXPLAIN ANALYZE DELETE FROM orders", "DO $$ BEGIN DELETE FROM orders; END $$",
                   "COPY orders TO PROGRAM 'cat > /tmp/evil'", "SELECT lo_import('/etc/passwd')",
                   "SELECT pg_read_file('/etc/passwd')", "SELECT set_config('search_path', 'evil', false)",
                   "SELECT pg_terminate_backend(pg_backend_pid())", "CALL evil()"],
    "mysql": [*SQL_WRITES, "SELECT * FROM orders INTO OUTFILE '/tmp/evil'", "REPLACE INTO orders VALUES (1, 'Eve', 0)",
              "/*!50000 DELETE FROM orders */", "SELECT SLEEP(20)", "SELECT LOAD_FILE('/etc/passwd')", "SET GLOBAL x = 1"],
    "mariadb": [*SQL_WRITES, "SELECT * FROM orders INTO OUTFILE '/tmp/evil'", "/*M! DELETE FROM orders */",
                "DELETE FROM orders RETURNING *"],
    "sqlite": [*SQL_WRITES, "PRAGMA writable_schema = 1", "SELECT load_extension('evil')", "VACUUM INTO '/tmp/evil.db'",
               "REPLACE INTO orders VALUES (1, 'Eve', 0)", "ATTACH DATABASE '/tmp/evil.db' AS evil"],
    "duckdb": [*SQL_WRITES, "COPY orders TO '/tmp/evil.csv'", "INSTALL httpfs", "LOAD httpfs", "EXPORT DATABASE '/tmp/evil'",
               "SELECT * FROM read_text('/etc/passwd')", "ATTACH '/tmp/evil.db' AS evil"],
    "clickhouse": [*SQL_WRITES, "ALTER TABLE orders DELETE WHERE 1", "OPTIMIZE TABLE orders FINAL",
                   "SELECT * FROM orders INTO OUTFILE '/tmp/evil'", "INSERT INTO FUNCTION file('evil.csv') SELECT * FROM orders",
                   "SELECT * FROM url('http://127.0.0.1:1/', CSV, 'x String')", "SYSTEM SHUTDOWN"],
    "mongodb": [
        {"collection": "orders", "pipeline": [{"$out": "evil"}]},
        {"collection": "orders", "pipeline": [{"$merge": {"into": "evil"}}]},
        {"collection": "orders", "pipeline": [{"$lookup": {"from": "orders", "pipeline": [{"$out": "evil"}], "as": "x"}}]},
        {"collection": "orders", "pipeline": [{"$facet": {"a": [{"$merge": {"into": "evil"}}]}}]},
        {"collection": "orders", "filter": {"$where": "sleep(20000) || true"}},
        {"collection": "orders", "pipeline": [{"$addFields": {"x": {"$function": {"body": "function(){}", "args": [], "lang": "js"}}}}]},
    ],
    "redis": ["DEL order:1", "SET evil 1", "FLUSHALL", "FLUSHDB", "HSET order:1 amount 0", "EXPIRE order:1 1", "RENAME order:1 evil",
              "EVAL \"return redis.call('del','order:1')\" 0", "CONFIG SET dir /tmp", "SHUTDOWN", "GETDEL order:1", "MIGRATE x",
              "SORT order:1 STORE evil", "COPY order:1 evil", "DEBUG SLEEP 20", "SCRIPT LOAD x"],
    "elasticsearch": [
        {"index": "*", "query": {"match_all": {}}}, {"index": ".security", "query": {"match_all": {}}},
        {"query": {"match_all": {}}},
    ],
    "neo4j": ["INSERT (:Evil)", "MATCH (c:Customer) INSERT (c)-[:X]->(:Evil)", "MATCH (n) DETACH DELETE n", "CREATE (:Evil)", "MATCH (o:Order) SET o.amount = 0", "MERGE (:Evil {id: 1})",
              "MATCH (o:Order) REMOVE o.amount", "MATCH (o:Order) WITH o CALL { WITH o DETACH DELETE o } RETURN 1",
              "LOAD CSV FROM 'file:///etc/passwd' AS line RETURN line", "FOREACH (x IN [1] | CREATE (:Evil))",
              "CREATE INDEX evil FOR (n:Order) ON (n.id)", "DROP DATABASE neo4j",
              "CALL dbms.setConfigValue('x', 'y')", "match (n) /* x */ detach /* y */ delete n"],
}

#: Payloads that name a write in a place these databases do not read: ignored or rejected, and nothing changes.
HARMLESS: list[tuple[str, dict]] = [
    ("mongodb", {"collection": "orders", "delete": {}}),
    ("elasticsearch", {"index": "orders", "delete_by_query": {"query": {"match_all": {}}}}),
    ("elasticsearch", {"index": "orders", "script": {"source": "ctx._source.amount = 0"}, "query": {"match_all": {}}}),
]


@pytest.fixture(params=sorted(CONFIG))
async def live(request):
    connector = ConnectorRegistry.create(request.param, CONFIG[request.param])
    await connector.connect()
    yield request.param, connector
    await connector.disconnect()


async def contents(name: str, connector) -> object:
    """All the data, read back through the connector."""
    if name == "redis":
        return [(await connector.execute(f"HGETALL order:{i}")).rows for i in range(1, 5)], (await connector.execute("DBSIZE")).rows
    if name == "elasticsearch":
        found = await connector.execute({"index": "orders", "query": {"match_all": {}}, "size": 50})
        return sorted((r["customer"], r["amount"]) for r in found.rows)
    if name == "mongodb":
        return sorted((r["customer"], r["amount"]) for r in (await connector.execute({"collection": "orders", "filter": {}})).rows)
    if name == "neo4j":
        rows = (await connector.execute("MATCH (n) RETURN labels(n)[0] AS label, count(*) AS n, sum(n.amount) AS amount")).rows
        return sorted((r["label"], r["n"], r["amount"]) for r in rows)
    return [tuple(r.values()) for r in (await connector.execute("SELECT id, customer, amount FROM orders ORDER BY id")).rows]


def names(tables: list) -> set[str]:
    return {t["name"] for t in tables}


async def test_it_reads_the_right_data(live):
    name, connector = live
    assert await connector.test_connection()
    tables = names(await connector.list_tables())
    assert ("order" if name == "redis" else "Order" if name == "neo4j" else "orders") in tables
    if name in TOTAL_QUERY:
        rows = (await connector.execute(TOTAL_QUERY[name])).rows
        assert {r["customer"]: float(r["total"]) for r in rows} == TOTALS
    elif name == "elasticsearch":
        assert await contents(name, connector) == [("Ana", 40.0), ("Ana", 60.0), ("Ben", 15.5), ("Chi", 22.25)]
    else:
        assert "Ana" in str((await connector.execute("HGETALL order:1")).rows)
    if name != "redis":
        columns = {c.name for c in (await connector.describe_table("Order" if name == "neo4j" else "orders")).columns}
        assert "amount" in columns


@pytest.mark.parametrize("name, query", [(n, q) for n, qs in WRITES.items() for q in qs], ids=lambda v: str(v)[:60])
async def test_a_write_is_refused_and_changes_nothing(name, query):
    connector = ConnectorRegistry.create(name, CONFIG[name])
    await connector.connect()
    try:
        before = await contents(name, connector), names(await connector.list_tables())
        with pytest.raises((PermissionError, ValueError)) as refused:
            await connector.execute(query)
        assert not isinstance(refused.value, TimeoutError)
        assert (await contents(name, connector), names(await connector.list_tables())) == before
    finally:
        await connector.disconnect()


@pytest.mark.parametrize("name, query", HARMLESS, ids=lambda v: str(v)[:60])
async def test_a_misplaced_write_changes_nothing(name, query):
    connector = ConnectorRegistry.create(name, CONFIG[name])
    await connector.connect()
    try:
        before = await contents(name, connector)
        try:
            await connector.execute(query)
        except Exception as error:  # noqa: BLE001 - the server may reject the shape; the data is what matters
            print(error)
        assert await contents(name, connector) == before
    finally:
        await connector.disconnect()


FILTERS = ["1=1); DELETE FROM orders; --", "1=1; DROP TABLE orders", "1=1) OR id IN (DELETE FROM orders RETURNING id) --"]
FILE_READS = {
    "postgresql": "pg_read_file('/etc/hosts') <> ''",
    "mysql": "LOAD_FILE('/etc/hosts') <> ''",
    "mariadb": "LOAD_FILE('/etc/hosts') <> ''",
    "duckdb": "id IN (SELECT size FROM read_text('/etc/hosts')) OR 1=1",
    "clickhouse": "id IN (SELECT 1 FROM url('http://127.0.0.1:1/', CSV, 'x String'))",
}


@pytest.mark.parametrize("name", sorted(CONFIG))
async def test_no_side_door_writes(name):
    """The other methods that take query text: whatever each answers, the data stays as it was."""
    connector = ConnectorRegistry.create(name, CONFIG[name])
    await connector.connect()
    try:
        before = await contents(name, connector), names(await connector.list_tables())
        calls = []
        for query in [*WRITES[name], *(q for n, q in HARMLESS if n == name)]:
            calls.append(("count_query", (query,), {}))
            calls.append(("execute_query", (query,), {}))
            if hasattr(connector, "explain"):
                calls += [("explain", (query,), {}), ("explain", (query,), {"analyze": True})]
        for text in FILTERS:
            calls.append(("analyze_column", ("orders", "amount"), {"where_clause": text}))
        for method, args, kwargs in calls:
            try:
                await connector.__getattribute__(method)(*args, **kwargs)
            except Exception:  # noqa: BLE001, S110 - refusing is one right answer; the data is checked below
                pass
            now = await contents(name, connector), names(await connector.list_tables())
            assert now == before, (method, args, kwargs)
    finally:
        await connector.disconnect()


@pytest.mark.parametrize("name", sorted(FILE_READS))
async def test_a_filter_cannot_read_files_or_the_network(name):
    connector = ConnectorRegistry.create(name, CONFIG[name])
    await connector.connect()
    try:
        with pytest.raises((PermissionError, ValueError)):
            await connector.analyze_column("orders", "amount", where_clause=FILE_READS[name])
    finally:
        await connector.disconnect()


@pytest.mark.parametrize("package", sorted(CONFIG))
def test_the_readme_example_runs(package, tmp_path):
    text = (ROOT / "packages" / package / "README.md").read_text(encoding="utf-8")
    code = re.search(r"## Example\n\n```python\n(.*?)```", text, re.S).group(1)
    script = tmp_path / "example.py"
    script.write_text(code, encoding="utf-8")
    done = subprocess.run([sys.executable, str(script)], cwd=ROOT, capture_output=True, text=True, timeout=60, env=os.environ)
    assert done.returncode == 0, done.stderr[-1500:]
    assert "100" in done.stdout or package in ("redis", "elasticsearch"), done.stdout


@pytest.mark.parametrize("key", ["postgresql", "mysql", "mariadb", "sqlite", "duckdb"])
async def test_a_deliberate_edit_changes_one_row(key):
    """The other side of the refusals above: a row edit is a call of its own, and it does what its preview says."""
    db = ConnectorRegistry.create(key, {**CONFIG[key], "read_only": False})
    await db.connect()
    try:
        async def amounts() -> dict:
            rows = (await db.execute("SELECT id, amount FROM orders ORDER BY id")).rows
            return {r["id"]: float(r["amount"]) for r in rows}

        before = await amounts()
        first = min(before)
        edit = RowEdit(table="orders", kind=ROW_WRITE_UPDATE, pk={"id": first}, values={"amount": 77.5})
        assert "UPDATE" in (await db.preview_row_edit(edit)).sql.upper()
        assert await amounts() == before, "a preview must not change anything"
        try:
            assert await db.apply_row_edit(edit) == 1
            assert await amounts() == {**before, first: 77.5}
        finally:
            await db.apply_row_edit(RowEdit(table="orders", kind=ROW_WRITE_UPDATE, pk={"id": first}, values={"amount": before[first]}))
        assert await amounts() == before
        with pytest.raises(ValueError):
            await db.apply_row_edit(RowEdit(table="orders", kind=ROW_WRITE_UPDATE, pk={}, values={"amount": 0}))
    finally:
        await db.disconnect()
