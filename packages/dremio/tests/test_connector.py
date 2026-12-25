"""DremioConnector against a fake transport (no Flight server needed).

The fake implements the connector's three-method transport protocol and
records every SQL string, so the tests assert on exactly what would have
been sent to Dremio over Arrow Flight.
"""

from __future__ import annotations

import pytest
from datalic_db_core.read_only import ReadOnlyViolationError

from datalic_dremio import CAPABILITIES, DremioConnector, DremioQueryError, QueryResult
from datalic_dremio.connector import FlightTransport, quote_path, split_path


class FakeTransport:
    def __init__(self) -> None:
        self.sql: list[str] = []
        self.answers: list[tuple[str, list[str], list[tuple]]] = []
        self.opened = 0
        self.closed = 0
        self.fail_with: Exception | None = None

    def on(self, needle: str, columns: list[str], rows: list[tuple]) -> None:
        self.answers.append((needle, columns, rows))

    def open(self) -> None:
        self.opened += 1

    def close(self) -> None:
        self.closed += 1

    def query(self, sql: str, max_rows: int | None) -> QueryResult:
        self.sql.append(sql)
        if self.fail_with:
            raise self.fail_with
        for needle, cols, rows in self.answers:
            if needle in sql:
                truncated = bool(max_rows) and len(rows) > max_rows
                return QueryResult(cols, ["string"] * len(cols),
                                   rows[:max_rows] if truncated else rows, truncated)
        return QueryResult(["EXPR$0"], ["int32"], [(1,)])


@pytest.fixture
def fake() -> FakeTransport:
    return FakeTransport()


@pytest.fixture
def conn(fake) -> DremioConnector:
    return DremioConnector({"schema": "Samples.folder"}, transport=fake)


async def test_connect_once_and_test_connection(conn, fake):
    assert await conn.test_connection() is True
    await conn.connect()
    assert fake.opened == 1
    await conn.disconnect()
    assert fake.closed == 1


async def test_test_connection_false_on_error(conn, fake):
    fake.fail_with = DremioQueryError("auth failed")
    assert await conn.test_connection() is False


def test_flight_transport_requires_credentials():
    pytest.importorskip("pyarrow.flight")
    t = FlightTransport({"host": "127.0.0.1", "port": 1})
    with pytest.raises(ValueError, match="personal access token"):
        t.open()


def test_path_helpers_quote_each_segment():
    assert split_path("space.folder") == ["space", "folder"]
    assert quote_path("@admin.My Folder") == '"@admin"."My Folder"'
    assert quote_path(["a.b", "c"]) == '"a.b"."c"'
    with pytest.raises(ValueError):
        split_path("")
    with pytest.raises(ValueError):
        quote_path('evil"; DROP')


async def test_catalogs_are_first_path_segments_without_system(conn, fake):
    fake.on("SCHEMATA", ["s"], [("INFORMATION_SCHEMA",), ("Samples",), ("Samples.folder",),
                                 ("sys",), ("sys.cache",), ("@admin",), ("pg",)])
    assert await conn.list_catalogs() == ["@admin", "Samples", "pg"]
    assert "Samples.folder" in await conn.list_schemas()


async def test_list_tables_and_views_quote_dotted_paths(conn, fake):
    fake.on("TABLE_TYPE = 'VIEW'", ["n", "t"], [("v", "VIEW")])
    fake.on("TABLE_TYPE <> 'SYSTEM_TABLE'", ["n", "t"], [("t1", "TABLE"), ("v", "VIEW")])
    tables = await conn.list_tables()
    assert tables[0] == {"name": "t1", "schema": "Samples.folder", "table_type": "TABLE",
                         "fully_qualified": '"Samples"."folder"."t1"'}
    assert "TABLE_SCHEMA = 'Samples.folder'" in fake.sql[-1]
    views = await conn.list_views("sp")
    assert views == [{"name": "v", "schema": "sp", "table_type": "VIEW",
                      "fully_qualified": '"sp"."v"'}]


async def test_list_tables_refuses_quote_in_path(conn):
    with pytest.raises(ValueError):
        await conn.list_tables("x' OR '1'='1")


async def test_no_default_schema_is_a_clear_error(fake):
    c = DremioConnector({}, transport=fake)
    with pytest.raises(ValueError, match="schema is required"):
        await c.list_tables()


async def test_describe_table(conn, fake):
    fake.on('"COLUMNS"', ["column_name", "data_type", "nl"],
            [("id", "INTEGER", "NO"), ("name", "CHARACTER VARYING", "YES")])
    fake.on('SELECT TABLE_TYPE AS t', ["t"], [("VIEW",)])
    s = await conn.describe_table("t1")
    assert [c.name for c in s.columns] == ["id", "name"]
    assert s.columns[0].nullable is False and s.table_type == "VIEW"


async def test_describe_missing_table(conn, fake):
    fake.on('"COLUMNS"', ["column_name", "data_type", "nl"], [])
    with pytest.raises(ValueError, match="table not found"):
        await conn.describe_table("nope")


async def test_execute_truncation_and_paging_wrap(conn, fake):
    fake.on("FROM t", ["a"], [(1,), (2,), (3,)])
    r = await conn.execute("SELECT a FROM t", max_rows=2)
    assert r.rows == [{"a": 1}, {"a": 2}] and r.truncated is True
    assert r.database_type == "dremio"
    await conn.execute("SELECT a FROM t;", max_rows=10, order_by="a", order_dir="desc",
                       offset=5)
    assert fake.sql[-1] == 'SELECT * FROM (SELECT a FROM t) AS _q ORDER BY "a" DESC LIMIT 11 OFFSET 5'


async def test_execute_bad_direction(conn):
    with pytest.raises(ValueError, match="unknown sort direction"):
        await conn.execute("SELECT 1", order_by="a", order_dir="up")


@pytest.mark.parametrize("sql", [
    "CREATE TABLE s.t AS SELECT 1",
    "DELETE FROM ice.t",
    "SELECT * FROM TABLE(pg.EXTERNAL_QUERY('DELETE FROM t'))",
    "ALTER PDS s.t REFRESH METADATA",
])
async def test_execute_refuses_before_sending(conn, fake, sql):
    with pytest.raises(ReadOnlyViolationError):
        await conn.execute(sql)
    assert fake.sql == []


async def test_explain(conn, fake):
    fake.on("EXPLAIN PLAN FOR", ["text", "json"], [("00-00 Screen", "{}")])
    r = await conn.explain("SELECT 1;")
    assert fake.sql[-1] == "EXPLAIN PLAN FOR SELECT 1" and r.plan_text == "{}"
    with pytest.raises(ValueError, match="EXPLAIN ANALYZE"):
        await conn.explain("SELECT 1", analyze=True)
    with pytest.raises(ReadOnlyViolationError):
        await conn.explain("DROP TABLE t")


async def test_version_and_database_stats(conn, fake):
    fake.on("sys.version", ["version"], [("25.0.0-202404051521110861-ed9515a8",)])
    fake.on("COUNT(*) AS c FROM INFORMATION_SCHEMA", ["c"], [(7,)])
    fake.on("SCHEMATA", ["s"], [("Samples",), ("sys",)])
    assert (await conn.get_version()).startswith("Dremio 25.0.0")
    st = await conn.get_database_stats()
    assert st.table_count == 7 and st.extra == {"catalogs": ["Samples"]}


async def test_version_falls_back_when_sys_version_fails(conn, fake):
    fake.fail_with = DremioQueryError("no sys")
    assert await conn.get_version() == "Dremio (unknown version)"


async def test_sample_read_rows_counts(conn, fake):
    fake.on("COUNT(*) AS c", ["c"], [(12,)])
    await conn.sample("t1", limit=3)
    assert fake.sql[-1] == 'SELECT * FROM "Samples"."folder"."t1" LIMIT 3'
    await conn.read_rows("t1", limit=5, offset=10, order_by="id", schema="sp")
    assert fake.sql[-1] == 'SELECT * FROM "sp"."t1" ORDER BY "id" ASC LIMIT 5 OFFSET 10'
    assert await conn.count_rows("t1") == 12
    assert (await conn.get_table_stats("t1")).row_count == 12
    assert await conn.count_query("SELECT * FROM t;") == 12
    assert fake.sql[-1] == "SELECT COUNT(*) AS c FROM (SELECT * FROM t) AS _c"
    with pytest.raises(ReadOnlyViolationError):
        await conn.count_query("VACUUM TABLE t EXPIRE SNAPSHOTS")


async def test_analyze_column_quotes_deep_path_and_builds_envelope(conn, fake):
    fake.on('"COLUMNS"', ["column_name", "data_type", "nl"],
            [("amount", "DECIMAL(10,2)", "YES"), ("name", "CHARACTER VARYING", "YES")])
    fake.on("COUNT(*) AS row_count", ["row_count", "non_null_count", "distinct_count",
                                      "min_val", "max_val", "avg_val", "stddev_val"],
            [(10, 8, 3, 1, 9, 4.5, 1.25)])
    fake.on('AS "value"', ["value", "cnt"], [("1", 5), ("9", 3)])
    env = await conn.analyze_column(table="t1", column="amount", where_clause="amount > 0",
                                    top_n=5, schema="sp.deep.folder")
    core = next(s for s in fake.sql if "row_count" in s)
    assert 'FROM "sp"."deep"."folder"."t1" WHERE (amount > 0)' in core
    assert "STDDEV_SAMP" in core
    assert env["null_count"] == 2 and env["inferred_type"] == "numeric"
    assert env["mean"] == 4.5 and env["stddev"] == 1.25
    assert env["top_values"] == [{"value": "1", "count": 5}, {"value": "9", "count": 3}]
    assert env["schema_type"] == "decimal(10,2)"


async def test_analyze_column_refuses_write_in_where_clause(conn, fake):
    fake.on('"COLUMNS"', ["column_name", "data_type", "nl"], [("a", "INTEGER", "YES")])
    with pytest.raises(ReadOnlyViolationError):
        await conn.analyze_column("t1", "a", where_clause="1=1; DROP TABLE t")


async def test_analyze_column_high_cardinality_skips_top_n(conn, fake):
    fake.on('"COLUMNS"', ["column_name", "data_type", "nl"], [("a", "VARCHAR", "YES")])
    fake.on("COUNT(*) AS row_count", ["row_count", "non_null_count", "distinct_count",
                                      "min_val", "max_val"], [(1000, 1000, 900, "a", "z")])
    env = await conn.analyze_column("t1", "a", top_n=10)
    assert env["top_values"] is None and "high cardinality" in env["top_values_skipped_reason"]
    assert env["inferred_type"] == "string"


async def test_analyze_column_top_n_bounds(conn):
    with pytest.raises(ValueError, match="top_n"):
        await conn.analyze_column("t1", "a", top_n=0)


async def test_get_column_stats(conn, fake):
    fake.on('"COLUMNS"', ["column_name", "data_type", "nl"], [("a", "INTEGER", "YES")])
    fake.on("COUNT(*) AS row_count", ["row_count", "non_null_count", "distinct_count",
                                      "min_val", "max_val", "avg_val", "stddev_val"],
            [(4, 4, 2, 1, 2, 1.5, 0.5)])
    fake.on('AS "value"', ["value", "cnt"], [("1", 2), ("2", 2)])
    stats = await conn.get_column_stats("t1")
    assert stats["a"].distinct_count == 2 and stats["a"].is_categorical
    assert stats["a"].sample_values[0] == {"value": "1", "count": 2, "pct": 50.0}


async def test_introspect_scope(conn, fake):
    fake.on("SCHEMATA", ["s"], [("Samples",), ("sys",), ("INFORMATION_SCHEMA",)])
    assert (await conn.introspect_scope())["databases"] == [
        {"name": "Samples", "schema_count": 0, "table_count": 0}]


def test_capabilities_and_authoring_hook():
    assert CAPABILITIES.write is False and CAPABILITIES.explain is True
    assert "EXTERNAL_QUERY" in DremioConnector.authoring_guidance


def test_entry_point_registered():
    from importlib.metadata import distribution

    eps = [ep for ep in distribution("datalic-dremio").entry_points
           if ep.group == "datalic.connectors"]
    assert [(e.name, e.value) for e in eps] == [("dremio", "datalic_dremio:DremioConnector")]
