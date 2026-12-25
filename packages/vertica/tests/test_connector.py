"""Unit tests for the Vertica connector against a fake driver session."""

from __future__ import annotations

import inspect

import pytest
from datalic_db_core import (
    ANALYZE_COLUMN_PARAMS,
    CONSTRAINT_CHECK,
    CONSTRAINT_FOREIGN_KEY,
    CONSTRAINT_PRIMARY_KEY,
    DatabaseConnector,
    SupportsAnalyzeColumn,
    SupportsConstraints,
    SupportsExplain,
    SupportsIndexes,
    SupportsQueryCount,
    SupportsRowCount,
    SupportsRowRead,
    SupportsRunningQueries,
    SupportsSample,
    SupportsSlowQueries,
    SupportsTableStats,
)
from datalic_db_core.read_guard import ReadOnlyQueryError

from datalic_vertica import CAPABILITIES, VerticaConnector
from datalic_vertica.authoring import AUTHORING_GUIDANCE
from datalic_vertica.session import READ_ONLY_SESSION_SQL, VerticaSession

from .fakes import FakeSession


def make(responses=None, fail_on=None, **config):
    session = FakeSession(responses, fail_on=fail_on)
    cfg = {"host": "h", "database": "VMart", "username": "dbadmin", "password": "p", **config}
    return VerticaConnector(cfg, session_factory=lambda _cfg: session), session


class TestProtocols:
    @pytest.mark.parametrize("proto", [
        DatabaseConnector, SupportsIndexes, SupportsConstraints, SupportsTableStats,
        SupportsSlowQueries, SupportsRunningQueries, SupportsSample, SupportsRowRead,
        SupportsRowCount, SupportsQueryCount, SupportsAnalyzeColumn, SupportsExplain,
    ])
    def test_implements(self, proto):
        conn, _ = make()
        assert isinstance(conn, proto)

    def test_analyze_column_accepts_every_protocol_keyword(self):
        params = inspect.signature(VerticaConnector.analyze_column).parameters
        for name in ANALYZE_COLUMN_PARAMS:
            assert name in params

    def test_capabilities(self):
        assert CAPABILITIES.write is False and CAPABILITIES.explain is True

    def test_entry_point_key(self):
        from importlib.metadata import entry_points

        eps = {ep.name: ep.value for ep in entry_points().select(group="datalic.connectors")}
        assert eps.get("vertica") == "datalic_vertica:VerticaConnector"

    def test_read_only_session_statement(self):
        assert READ_ONLY_SESSION_SQL == "SET SESSION CHARACTERISTICS AS TRANSACTION READ ONLY"


class _Cursor:
    def __init__(self, log):
        self.log, self.description = log, [("A",)]

    def execute(self, sql, params=None, use_prepared_statements=None):
        self.log.append(sql)

    def fetchmany(self, n):
        return [(1,)] * n

    def fetchall(self):
        return [(1,)]

    def close(self):
        pass


class _Raw:
    def __init__(self):
        self.log = []

    def cursor(self):
        return _Cursor(self.log)


def test_session_timeout_sets_and_resets_runtimecap():
    raw = _Raw()
    cols, rows = VerticaSession(raw).query("SELECT a FROM t", None, 2, 9)
    assert raw.log == ["SET SESSION RUNTIMECAP '9 SECONDS'", "SELECT a FROM t",
                       "SET SESSION RUNTIMECAP NONE"]
    assert cols == ["A"] and len(rows) == 2


class TestExecute:
    async def test_caps_with_limit(self):
        conn, s = make([("FROM t", (["a"], [(i,) for i in range(5)]))])
        res = await conn.execute("SELECT a FROM t ORDER BY a;", max_rows=3)
        assert s.calls[-1][0] == "SELECT a FROM t ORDER BY a\nLIMIT 4"
        assert res.truncated and res.row_count == 3

    async def test_existing_limit_not_doubled(self):
        conn, s = make()
        await conn.execute("SELECT a FROM t LIMIT 2", max_rows=10)
        assert s.calls[-1][0] == "SELECT a FROM t LIMIT 2"

    async def test_sort_and_page(self):
        conn, s = make()
        await conn.execute("SELECT * FROM t", max_rows=5, order_by="Amt", order_dir="desc", offset=10)
        assert s.calls[-1][0] == 'SELECT * FROM (\nSELECT * FROM t\n) AS dq ORDER BY "Amt" DESC LIMIT 6 OFFSET 10'

    async def test_meta_function_refused_before_driver(self):
        conn, s = make()
        with pytest.raises(ReadOnlyQueryError):
            await conn.execute("SELECT CLOSE_ALL_SESSIONS()")
        assert s.calls == []

    async def test_rollback_after_every_statement_and_failure(self):
        conn, s = make(fail_on="boom")
        await conn.execute("SELECT 1 FROM t")
        with pytest.raises(RuntimeError):
            await conn.execute("SELECT boom FROM t")
        assert s.rollbacks == 2

    async def test_timeout_passed(self):
        conn, s = make()
        await conn.execute("SELECT 1 FROM t", timeout_seconds=4)
        assert s.calls[-1][3] == 4

    async def test_read_rows_sample_counts_explain(self):
        conn, s = make([("COUNT(*)", (["n"], [(4,)])), ("EXPLAIN", (["QUERY PLAN"], [("a",), ("b",)]))])
        await conn.read_rows("orders", 10, 20, order_by="id")
        assert s.calls[-1][0] == 'SELECT * FROM "public"."orders" ORDER BY "id" ASC LIMIT 10 OFFSET 20'
        await conn.sample("orders", 2)
        assert s.calls[-1][0] == 'SELECT * FROM "public"."orders" LIMIT 2'
        assert await conn.count_rows("orders") == 4
        assert await conn.count_query("SELECT * FROM t") == 4
        plan = await conn.explain("SELECT * FROM t;")
        assert plan.plan_text == "a\nb" and s.calls[-1][0] == "EXPLAIN SELECT * FROM t"
        with pytest.raises(ReadOnlyQueryError):
            await conn.explain("SELECT PURGE()")


class TestIntrospection:
    async def test_schemas_tables_views(self):
        conn, s = make([
            ("v_catalog.schemata", (["schema_name"], [("public",), ("v_txtindex",), ("store",)])),
            ("v_catalog.tables", (["table_schema", "table_name"], [("store", "Sales")])),
            ("v_catalog.views", (["table_schema", "table_name"], [("store", "v1")])),
        ])
        assert await conn.list_schemas() == ["public", "store"]
        assert (await conn.list_tables("STORE"))[0] == {
            "name": "Sales", "schema": "store", "fully_qualified": '"store"."Sales"',
            "table_type": "TABLE"}
        assert s.calls[-1][1] == ["STORE"]
        assert (await conn.list_views("store"))[0]["table_type"] == "VIEW"

    async def test_describe_and_constraints(self):
        cons = (["constraint_name", "constraint_type", "column_name", "reference_table_schema",
                 "reference_table_name", "reference_column_name"], [
            ("pk", "p", "id", None, None, None), ("fk", "f", "cust", "public", "customers", "id")])
        conn, _ = make([
            ("FROM v_catalog.columns", (["column_name", "data_type", "is_nullable",
                                         "column_default", "ordinal_position"], [
                ("id", "int", False, None, 1), ("cust", "int", True, None, 2),
                ("amount", "numeric(10,2)", True, "0", 3), ("ts", "timestamptz", True, None, 4)])),
            ("v_catalog.constraint_columns", cons),
            ("COUNT(*) AS n FROM v_catalog.views", (["n"], [(0,)])),
            ("table_constraints", (["constraint_name", "predicate"], [("ck", "(amount >= 0)")])),
        ])
        res = await conn.describe_table("t")
        by = {c.name: c for c in res.columns}
        assert by["id"].primary_key and not by["id"].nullable
        assert by["cust"].foreign_key == "customers.id"
        assert by["amount"].data_type == "decimal" and by["ts"].data_type == "datetime"
        got = {c.name: c for c in await conn.get_constraints("t")}
        assert got["pk"].kind == CONSTRAINT_PRIMARY_KEY
        assert got["fk"].kind == CONSTRAINT_FOREIGN_KEY and got["fk"].referenced_columns == ["id"]
        assert got["ck"].kind == CONSTRAINT_CHECK

    async def test_projections_as_indexes_and_stats(self):
        conn, _ = make([
            ("v_catalog.projections", (["projection_name", "is_super_projection",
                                        "table_column_name", "sort_position"], [
                ("t_super", True, "id", 0), ("t_super", True, "ts", 1)])),
            ("projection_storage WHERE", (["projection_name", "rc", "ub"], [
                ("t_b0", 100, 1000), ("t_b1", 100, 1000)])),
        ])
        idx = await conn.get_indexes("t")
        assert idx[0].index_type == "projection" and idx[0].columns == ["id", "ts"]
        st = await conn.get_table_stats("t")
        assert st.row_count == 100 and st.total_size_bytes == 2000

    async def test_database_stats_running_slow(self):
        conn, s = make([
            ("VERSION()", (["v"], [("Vertica Analytic Database v24.1.0",)])),
            ("CURRENT_DATABASE", (["name"], [("VMart",)])),
            ("COUNT(*) AS n FROM v_catalog.tables", (["n"], [(7,)])),
            ("SUM(used_bytes)", (["b"], [(2048,)])),
            ("COUNT(*) AS n FROM v_monitor.sessions", (["n"], [(3,)])),
            ("statement_id IS NOT NULL", (["session_id", "user_name", "current_statement", "ms"],
                                          [("s1", "u", "SELECT 1", 12)])),
            ("query_requests", (["request", "request_duration_ms", "user_name",
                                 "processed_row_count"], [("SELECT 2", 500, "u", 1)])),
        ])
        db = await conn.get_database_stats()
        assert db.table_count == 7 and db.total_size_bytes == 2048 and db.active_connections == 3
        assert (await conn.get_running_queries())[0].pid == "s1"
        assert (await conn.get_slow_queries(2))[0].avg_time_ms == 500.0
        assert s.calls[-1][0].endswith("LIMIT 2")

    async def test_test_connection_false_on_error(self):
        conn, _ = make(fail_on="SELECT 1")
        assert await conn.test_connection() is False


class TestAnalyzeColumn:
    async def test_profile(self):
        conn, s = make([
            ("FROM v_catalog.columns", (["column_name", "data_type"], [("amount", "numeric(10,2)")])),
            ("COUNT(*) AS row_count", (["row_count", "non_null_count", "distinct_count",
                                        "min_val", "max_val", "avg_val", "stddev_val"],
                                       [(10, 9, 3, 1, 5, 2.5, 1.0)])),
            ("GROUP BY", (["value", "cnt"], [("1", 5)])),
        ])
        env = await conn.analyze_column(table="t", column="amount", schema="store")
        assert env["inferred_type"] == "numeric" and env["top_values"]
        core = next(q for q in s.sqls if "row_count" in q)
        assert '"store"."t"' in core and "STDDEV_SAMP" in core

    async def test_where_clause_guarded(self):
        conn, s = make()
        with pytest.raises(ReadOnlyQueryError):
            await conn.analyze_column(table="t", column="a", where_clause="PURGE_TABLE('t') = 0")
        assert s.calls == []


class TestAuthoring:
    def test_connector_exposes_guidance(self):
        assert VerticaConnector.authoring_guidance == AUTHORING_GUIDANCE

    def test_guidance_is_brain_not_cage(self):
        for token in ("QoQ", "MoM", "YoY", "EMEA", "APAC", "revenue", "customer",
                      "region", "§", "per doc", "bug-"):
            assert token not in AUTHORING_GUIDANCE
