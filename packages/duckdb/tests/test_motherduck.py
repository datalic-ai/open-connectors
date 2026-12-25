"""MotherDuck key on the DuckDB driver (no MotherDuck account needed).

``duckdb.connect`` is swapped for a recorder that opens an in-memory DuckDB
with two attached databases, which is exactly what a MotherDuck connection
looks like to the client: several databases, one of them current. The
tests assert the connect arguments (token in config, never in the path;
saas_mode on), the database-scoped introspection, and the extra guard.
"""

from __future__ import annotations

import logging

import duckdb
import pytest
from datalic_db_core.read_only import ReadOnlyViolationError
from datalic_db_core.read_guard import ReadOnlyQueryError
from datalic_db_core.read_guard_corpus import BYPASS_ATTEMPTS, LEGITIMATE_READS

import datalic_duckdb.motherduck as md
from datalic_duckdb import DuckDBConnector, MotherDuckConnector
from datalic_duckdb.motherduck import enforce_motherduck_read_only


@pytest.fixture(autouse=True)
def _quiet(caplog):
    caplog.set_level(logging.ERROR)


@pytest.fixture
def calls(monkeypatch):
    seen: list[tuple] = []
    real_connect = duckdb.connect

    def fake_connect(path, read_only=False, config=None):
        seen.append((path, read_only, dict(config or {})))
        con = real_connect(":memory:")
        con.execute("ATTACH ':memory:' AS sales_db")
        con.execute("ATTACH ':memory:' AS other_db")
        con.execute("CREATE SCHEMA sales_db.mart")
        con.execute("CREATE TABLE sales_db.main.orders (id INTEGER, city VARCHAR, amount DOUBLE)")
        con.execute("INSERT INTO sales_db.main.orders VALUES "
                    "(1,'hanoi',10),(2,'hanoi',20),(3,'dublin',NULL),(4,'paris',7)")
        con.execute("CREATE VIEW sales_db.main.big_orders AS "
                    "SELECT * FROM sales_db.main.orders WHERE amount > 8")
        con.execute("CREATE TABLE other_db.main.orders (secret VARCHAR)")
        con.execute("USE sales_db")
        return con

    monkeypatch.setattr(md.duckdb, "connect", fake_connect)
    return seen


@pytest.fixture
def conn(calls):
    return MotherDuckConnector({"database": "sales_db", "token": "tok-123"})


def test_key_and_family_subclass():
    assert MotherDuckConnector.database_type == "motherduck"
    assert issubclass(MotherDuckConnector, DuckDBConnector)
    assert "LIMIT" in MotherDuckConnector.authoring_guidance


async def test_connect_puts_token_in_config_not_path(conn, calls):
    assert await conn.test_connection() is True
    path, read_only, config = calls[0]
    assert path == "md:sales_db?saas_mode=true"
    assert "tok-123" not in path
    assert config["motherduck_token"] == "tok-123"
    assert config["custom_user_agent"] == "datalic-motherduck"
    assert read_only is False  # enforcement is the guard, always on


async def test_saas_mode_can_be_disabled(calls):
    c = MotherDuckConnector({"database": "sales_db", "token": "t", "saas_mode": False})
    await c.connect()
    assert calls[-1][0] == "md:sales_db"


async def test_missing_token_raises(calls):
    with pytest.raises(ValueError, match="requires 'token'"):
        await MotherDuckConnector({"database": "sales_db"}).connect()


def test_database_name_cannot_smuggle_url_params():
    with pytest.raises(ValueError, match="URL parameters"):
        MotherDuckConnector({"database": "db?motherduck_token=x", "token": "t"})


async def test_default_database_resolved_from_server(calls):
    c = MotherDuckConnector({"token": "t"})
    await c.connect()
    assert calls[-1][0] == "md:?saas_mode=true"
    assert c._database == "sales_db"


def test_guard_is_on_even_if_config_says_read_only_false(calls):
    assert MotherDuckConnector({"token": "t", "read_only": False})._read_only is True


async def test_introspection_is_scoped_to_connected_database(conn):
    assert set(await conn.list_catalogs()) >= {"sales_db", "other_db"}
    assert "mart" in await conn.list_schemas()
    tables = await conn.list_tables()
    assert [(t["name"], t["table_type"]) for t in tables] == [
        ("big_orders", "VIEW"), ("orders", "TABLE"),
    ]
    assert tables[1]["fully_qualified"] == '"main"."orders"'
    assert [v["name"] for v in await conn.list_views()] == ["big_orders"]
    desc = await conn.describe_table("orders")
    # other_db.main.orders has a 'secret' column — it must not leak in.
    assert [c.name for c in desc.columns] == ["id", "city", "amount"]
    assert desc.row_count == 4 and desc.database_type == "motherduck"
    with pytest.raises(ValueError, match="table not found"):
        await conn.describe_table("nope")


async def test_execute_preview_and_analyze_column(conn):
    r = await conn.execute("SELECT city, SUM(amount) AS s FROM orders GROUP BY ALL ORDER BY 1")
    assert r.row_count == 3
    page = await conn.read_rows("orders", limit=2, offset=1, order_by="id")
    assert [row["id"] for row in page.rows] == [2, 3]
    env = await conn.analyze_column(table="orders", column="amount", where_clause=None,
                                    top_n=5, schema="main")
    assert env["row_count"] == 4 and env["null_count"] == 1
    assert env["schema_type"] == "double" and env["min"] == 7
    stats = await conn.get_database_stats()
    assert stats.database_name == "sales_db" and stats.table_count == 2
    assert (await conn.get_version()).startswith("MotherDuck (DuckDB")
    scope = await conn.introspect_scope()
    assert "sales_db" in [d["name"] for d in scope["databases"]]


@pytest.mark.parametrize("sql", [
    "SELECT * FROM read_csv('s3://bucket/x.csv')",
    "SELECT * FROM read_parquet('https://example.com/x.parquet')",
    "SELECT * FROM read_json_auto('/etc/passwd')",
    "SELECT * FROM 's3://bucket/*.parquet'",
    "SELECT * FROM '/etc/passwd'",
    "SELECT * FROM 'data.csv'",
    "SELECT * FROM glob('/home/*')",
    "SELECT * FROM query('DELETE FROM orders')",
    "SELECT * FROM query_table('orders')",
    "SELECT getenv('HOME')",
    "SELECT * FROM duckdb_secrets()",
    "ATTACH 'md:other_db'",
    "CREATE SHARE s FROM sales_db",
    "COPY orders TO 's3://bucket/out.parquet'",
    "INSTALL httpfs",
    "DELETE FROM orders",
])
async def test_motherduck_bypasses_refused_before_execution(conn, sql):
    with pytest.raises(ReadOnlyQueryError):
        enforce_motherduck_read_only(sql)
    with pytest.raises(ReadOnlyViolationError):
        await conn.execute(sql)


@pytest.mark.parametrize("sql", BYPASS_ATTEMPTS)
def test_shared_bypass_corpus_refused(sql):
    with pytest.raises(ReadOnlyQueryError):
        enforce_motherduck_read_only(sql)


@pytest.mark.parametrize("sql", [
    *LEGITIMATE_READS,
    "SELECT city, COUNT(*) FROM orders GROUP BY ALL",
    "SELECT * FROM orders QUALIFY ROW_NUMBER() OVER (PARTITION BY city ORDER BY id) = 1",
    "SELECT date_trunc('month', current_date) AS m",
    "SELECT * FROM \"main\".\"orders\"",
])
def test_legitimate_reads_accepted(sql):
    enforce_motherduck_read_only(sql)


# --- Fixes from the live MotherDuck run (2026-11-20) -------------------------


async def test_query_response_reports_motherduck_not_duckdb(conn):
    """execute() used to hard-code database_type='duckdb' on the family path."""
    r = await conn.execute("SELECT id FROM orders ORDER BY id")
    assert r.database_type == "motherduck"
    assert (await conn.read_rows("orders", limit=1)).database_type == "motherduck"


async def test_execute_fetches_only_max_rows_plus_one(conn, monkeypatch):
    """A bare SELECT * must not pull the whole result to the client to show
    max_rows (live: 3.2M-row nyc.taxi took 38 s for 10 rows via fetchall)."""
    fetched: list[str] = []

    class Spy:
        def __init__(self, cur):
            self._cur = cur

        def __getattr__(self, name):
            if name in ("fetchall", "fetchmany"):
                fetched.append(name)
            return getattr(self._cur, name)

    real = MotherDuckConnector._run_on_cursor

    async def spying(self, fn):
        return await real(self, lambda cur: fn(Spy(cur)))

    monkeypatch.setattr(MotherDuckConnector, "_run_on_cursor", spying)
    r = await conn.execute("SELECT * FROM range(100000) t(i)", max_rows=10)
    assert r.row_count == 10 and r.truncated is True
    assert fetched == ["fetchmany"]


async def test_list_catalogs_hides_md_information_schema(calls, monkeypatch):
    c = MotherDuckConnector({"database": "sales_db", "token": "t"})
    await c.connect()
    c._conn.execute("ATTACH ':memory:' AS md_information_schema")
    assert "md_information_schema" not in await c.list_catalogs()


async def test_unscoped_listing_walks_every_schema_of_the_database(calls):
    """MotherDuck's ``sample_data`` keeps its tables in ``nyc`` / ``hn`` / … and an
    empty ``main``, so listing only the default schema showed no tables at all.
    The unscoped listing now walks every schema of the connected database; a
    relation outside the default schema is named ``schema.table`` and that name
    reads back through describe / count / read_rows."""
    c = MotherDuckConnector({"database": "sales_db", "token": "t"})
    await c.connect()
    c._conn.execute("CREATE SCHEMA sales_db.nyc")
    c._conn.execute("CREATE TABLE sales_db.nyc.taxi (fare DOUBLE)")
    c._conn.execute("INSERT INTO sales_db.nyc.taxi VALUES (3.5), (9.0), (1.25)")
    c._conn.execute("CREATE SCHEMA other_db.nyc")
    c._conn.execute("CREATE TABLE other_db.nyc.leak (secret VARCHAR)")

    tables = await c.list_tables()
    assert [(t["name"], t["schema"]) for t in tables] == [
        ("big_orders", "main"), ("orders", "main"), ("nyc.taxi", "nyc"),
    ]
    assert tables[2]["fully_qualified"] == '"nyc"."taxi"'
    # An explicit schema still lists only that schema, with bare names.
    assert [t["name"] for t in await c.list_tables("nyc")] == ["taxi"]

    desc = await c.describe_table("nyc.taxi")
    assert [col.name for col in desc.columns] == ["fare"] and desc.row_count == 3
    assert await c.count_rows("nyc.taxi") == 3
    assert await c.count_rows("taxi", "nyc") == 3
    page = await c.read_rows("nyc.taxi", limit=2, order_by="fare", order_dir="desc")
    assert [r["fare"] for r in page.rows] == [9.0, 3.5]
    # The default schema keeps its bare names.
    assert (await c.read_rows("orders", limit=1, order_by="id")).rows[0]["id"] == 1


async def test_schema_qualified_name_is_still_validated(conn):
    with pytest.raises(ValueError):
        await conn.describe_table('nyc.taxi"; DROP TABLE x; --')
