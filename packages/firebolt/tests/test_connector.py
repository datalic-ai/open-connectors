"""FireboltConnector against a fake DB-API connection (no network, no SDK calls).

The fake mimics the firebolt-sdk cursor surface the connector uses —
``execute(sql, params, timeout_seconds=...)``, ``description``,
``fetchall`` / ``fetchmany``, ``close`` — and records every statement so
the tests assert on what the connector actually sent.
"""

from __future__ import annotations

import pytest
from datalic_db_core.read_only import ReadOnlyViolationError

from datalic_firebolt import CAPABILITIES, FireboltConnector

CFG = {
    "client_id": "id", "client_secret": "secret", "account_name": "acct",
    "database": "db", "engine_name": "eng",
}


class FakeCursor:
    def __init__(self, conn: "FakeConn") -> None:
        self.conn = conn
        self.description = None
        self._rows: list[tuple] = []

    def execute(self, sql, params=None, timeout_seconds=None):
        self.conn.calls.append((sql, params, timeout_seconds))
        if self.conn.fail_on and self.conn.fail_on in sql:
            raise RuntimeError("engine error")
        for needle, cols, rows in self.conn.answers:
            if needle in sql:
                self.description = [(c,) for c in cols]
                self._rows = list(rows)
                return len(rows)
        self.description = [("?column?",)]
        self._rows = [(1,)]
        return 1

    def fetchall(self):
        return self._rows

    def fetchmany(self, n):
        return self._rows[:n]

    def close(self):
        self.conn.closed_cursors += 1


class FakeConn:
    def __init__(self) -> None:
        self.calls: list[tuple] = []
        self.answers: list[tuple[str, list[str], list[tuple]]] = []
        self.fail_on: str | None = None
        self.closed = False
        self.closed_cursors = 0

    def on(self, needle: str, cols: list[str], rows: list[tuple]) -> None:
        self.answers.append((needle, cols, rows))

    def cursor(self):
        return FakeCursor(self)

    def close(self):
        self.closed = True

    @property
    def sqls(self) -> list[str]:
        return [c[0] for c in self.calls]


@pytest.fixture
def fake() -> FakeConn:
    return FakeConn()


@pytest.fixture
def seen_kwargs() -> dict:
    return {}


@pytest.fixture
def conn(fake, seen_kwargs) -> FireboltConnector:
    def factory(**kwargs):
        seen_kwargs.update(kwargs)
        return fake

    return FireboltConnector(dict(CFG), connect_factory=factory)


async def test_connect_passes_service_account_and_binding(conn, fake, seen_kwargs):
    assert await conn.test_connection() is True
    assert seen_kwargs == {
        "client_id": "id", "client_secret": "secret", "account_name": "acct",
        "api_endpoint": "api.app.firebolt.io", "database": "db", "engine_name": "eng",
    }
    await conn.disconnect()
    assert fake.closed is True


async def test_api_endpoint_override(fake, seen_kwargs):
    def factory(**kwargs):
        seen_kwargs.update(kwargs)
        return fake

    c = FireboltConnector({**CFG, "api_endpoint": "api.staging.firebolt.io"},
                          connect_factory=factory)
    await c.connect()
    assert seen_kwargs["api_endpoint"] == "api.staging.firebolt.io"


async def test_missing_credentials_refused():
    c = FireboltConnector({"account_name": "a"}, connect_factory=lambda **k: None)
    with pytest.raises(ValueError, match="client_id, client_secret"):
        await c.connect()


async def test_test_connection_false_on_error(conn, fake):
    fake.fail_on = "SELECT 1"
    assert await conn.test_connection() is False


async def test_introspection_binds_parameters(conn, fake):
    fake.on("information_schema.catalogs", ["c"], [("db",), ("other",)])
    fake.on("information_schema.schemata", ["s"], [("information_schema",), ("public",)])
    fake.on("table_type IN (?)", ["n", "t"], [("v1", "VIEW")])
    fake.on("table_type IN (?, ?, ?, ?, ?)", ["n", "t"],
            [("events", "BASE TABLE"), ("v1", "VIEW")])
    assert await conn.list_catalogs() == ["db", "other"]
    assert await conn.list_schemas() == ["information_schema", "public"]
    tables = await conn.list_tables()
    assert tables[0] == {"name": "events", "schema": "public", "table_type": "TABLE",
                         "fully_qualified": '"public"."events"'}
    assert tables[1]["table_type"] == "VIEW"
    assert fake.calls[-1][1] == ["public", "BASE TABLE", "EXTERNAL", "FACT", "DIMENSION", "VIEW"]
    assert await conn.list_views("s2") == [{"name": "v1", "schema": "s2", "table_type": "VIEW",
                                            "fully_qualified": '"s2"."v1"'}]


async def test_describe_table_uses_metadata_rowcount(conn, fake):
    fake.on("information_schema.columns", ["n", "t", "nl"],
            [("id", "bigint", "NO"), ("name", "text", "YES"), ("ts", "timestamp", "YES")])
    fake.on("number_of_rows", ["t", "r", "cb", "ub", "la"],
            [("BASE TABLE", 1000, 2048, 8192, "2026-01-01")])
    s = await conn.describe_table("events")
    assert [c.name for c in s.columns] == ["id", "name", "ts"]
    assert s.columns[0].nullable is False and s.columns[1].nullable is True
    assert s.row_count == 1000 and s.total_size_bytes == 2048
    assert not any("COUNT(*)" in q for q in fake.sqls)


async def test_table_stats_falls_back_to_count(conn, fake):
    fake.on("number_of_rows", ["t", "r", "cb", "ub", "la"],
            [("EXTERNAL", None, None, None, None)])
    fake.on("SELECT COUNT(*) FROM", ["count"], [(7,)])
    st = await conn.get_table_stats("ext")
    assert st.row_count == 7
    assert 'SELECT COUNT(*) FROM "public"."ext"' in fake.sqls


async def test_describe_missing_table(conn, fake):
    fake.on("information_schema.columns", ["n", "t", "nl"], [])
    with pytest.raises(ValueError, match="table not found"):
        await conn.describe_table("nope")


async def test_execute_fetches_max_rows_plus_one_and_truncates(conn, fake):
    fake.on("FROM events", ["a"], [(1,), (2,), (3,), (4,)])
    r = await conn.execute("SELECT a FROM events", max_rows=2, timeout_seconds=9)
    assert r.rows == [{"a": 1}, {"a": 2}] and r.truncated is True
    assert r.database_type == "firebolt"
    assert fake.calls[-1] == ("SELECT a FROM events", None, 9)


async def test_execute_paging_wrap(conn, fake):
    await conn.execute("SELECT a FROM events;", max_rows=10, order_by="a",
                       order_dir="desc", offset=30)
    assert fake.sqls[-1] == (
        'SELECT * FROM (SELECT a FROM events) AS _q ORDER BY "a" DESC LIMIT 11 OFFSET 30'
    )


async def test_execute_bad_direction(conn):
    with pytest.raises(ValueError, match="unknown sort direction"):
        await conn.execute("SELECT 1", order_by="a", order_dir="up")


@pytest.mark.parametrize("sql", [
    "INSERT INTO events VALUES (1)",
    "COPY INTO events FROM 's3://bucket/'",
    "START ENGINE eng",
    "SELECT * FROM read_parquet(location => 's3://x')",
    "SELECT 1; DROP TABLE events",
])
async def test_execute_refuses_before_sending(conn, fake, sql):
    with pytest.raises(ReadOnlyViolationError):
        await conn.execute(sql)
    assert fake.calls == []


async def test_explain(conn, fake):
    fake.on("EXPLAIN", ["explain"], [("[0] [Projection]",), ("[1] [Scan]",)])
    r = await conn.explain("SELECT * FROM events;")
    assert fake.sqls[-1] == "EXPLAIN SELECT * FROM events"
    assert r.plan_text == "[0] [Projection]\n[1] [Scan]"
    with pytest.raises(ValueError, match="EXPLAIN ANALYZE"):
        await conn.explain("SELECT 1", analyze=True)
    with pytest.raises(ReadOnlyViolationError):
        await conn.explain("DELETE FROM events")


async def test_version_and_database_stats(conn, fake):
    fake.on("version()", ["version"], [("4.12.0",)])
    fake.on("SUM(compressed_bytes)", ["n", "b"], [(3, 4096)])
    assert await conn.get_version() == "Firebolt 4.12.0"
    st = await conn.get_database_stats()
    assert st.table_count == 3 and st.total_size_bytes == 4096 and st.database_name == "db"


async def test_version_unknown_when_function_missing(conn, fake):
    fake.fail_on = "version()"
    assert await conn.get_version() == "Firebolt (unknown version)"


async def test_sample_read_rows_counts(conn, fake):
    fake.on("COUNT(*)", ["c"], [(5,)])
    await conn.sample("events", limit=3)
    assert fake.sqls[-1] == 'SELECT * FROM "public"."events" LIMIT 3'
    await conn.read_rows("events", limit=4, offset=8, order_by="id")
    assert fake.sqls[-1] == 'SELECT * FROM "public"."events" ORDER BY "id" ASC LIMIT 4 OFFSET 8'
    assert await conn.count_rows("events", schema="s") == 5
    assert fake.sqls[-1] == 'SELECT COUNT(*) FROM "s"."events"'
    assert await conn.count_query("SELECT * FROM events;") == 5
    assert fake.sqls[-1] == "SELECT COUNT(*) FROM (SELECT * FROM events) AS _c"
    with pytest.raises(ReadOnlyViolationError):
        await conn.count_query("TRUNCATE TABLE events")


async def test_analyze_column_honours_schema(conn, fake):
    fake.on("column_name AS column_name", ["column_name", "data_type"],
            [("amount", "double precision"), ("name", "text")])
    fake.on("COUNT(*) AS row_count", ["row_count", "non_null_count", "distinct_count",
                                      "min_val", "max_val", "avg_val", "stddev_val"],
            [(10, 10, 2, 1.0, 9.0, 5.0, 2.5)])
    fake.on("AS value", ["value", "cnt"], [("1.0", 6), ("9.0", 4)])
    env = await conn.analyze_column(table="events", column="amount", where_clause="amount > 0",
                                    top_n=5, schema="sales")
    assert env["inferred_type"] == "numeric" and env["stddev"] == 2.5
    assert env["top_values"] == [{"value": "1.0", "count": 6}, {"value": "9.0", "count": 4}]
    core = next(q for q in fake.sqls if "row_count" in q)
    assert 'FROM "sales"."events" WHERE (amount > 0)' in core
    assert 'STDDEV_SAMP("amount")' in core
    topn = next(q for q in fake.sqls if "AS value" in q)
    assert 'CAST("amount" AS TEXT)' in topn
    assert fake.calls[0][1] == ["sales", "events"]


async def test_introspect_scope(conn, fake):
    fake.on("information_schema.catalogs", ["c"], [("db",)])
    assert (await conn.introspect_scope())["databases"][0]["name"] == "db"


def test_capabilities_authoring_and_entry_point():
    from importlib.metadata import distribution

    assert CAPABILITIES.write is False and CAPABILITIES.explain is True
    assert "READ_PARQUET" in FireboltConnector.authoring_guidance
    eps = [ep for ep in distribution("datalic-firebolt").entry_points
           if ep.group == "datalic.connectors"]
    assert [(e.name, e.value) for e in eps] == [
        ("firebolt", "datalic_firebolt:FireboltConnector")
    ]


def test_module_import_does_not_import_sdk():
    """Import-time purity: the SDK is only imported inside connect()."""
    import subprocess
    import sys

    out = subprocess.run(
        [sys.executable, "-c",
         "import sys, datalic_firebolt; print('firebolt.db' in sys.modules)"],
        capture_output=True, text=True, check=True,
    )
    assert out.stdout.strip() == "False"
