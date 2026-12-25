"""Unit tests for the Exasol connector against a fake driver session."""

from __future__ import annotations

import inspect

import pytest
from datalic_db_core import (
    ANALYZE_COLUMN_PARAMS,
    CONSTRAINT_FOREIGN_KEY,
    CONSTRAINT_PRIMARY_KEY,
    DatabaseConnector,
    SupportsAnalyzeColumn,
    SupportsConstraints,
    SupportsQueryCount,
    SupportsRowCount,
    SupportsRowRead,
    SupportsRunningQueries,
    SupportsSample,
    SupportsSlowQueries,
    SupportsTableStats,
)
from datalic_db_core.read_guard import ReadOnlyQueryError

from datalic_exasol import CAPABILITIES, ExasolConnector
from datalic_exasol.authoring import AUTHORING_GUIDANCE
from datalic_exasol.session import to_pyexasol

from .fakes import FakeSession


def make(responses=None, fail_on=None, **config):
    session = FakeSession(responses, fail_on=fail_on)
    cfg = {"host": "h", "username": "analyst", "password": "p", **config}
    return ExasolConnector(cfg, session_factory=lambda _cfg: session), session


class TestProtocols:
    @pytest.mark.parametrize("proto", [
        DatabaseConnector, SupportsConstraints, SupportsTableStats, SupportsSlowQueries,
        SupportsRunningQueries, SupportsSample, SupportsRowRead, SupportsRowCount,
        SupportsQueryCount, SupportsAnalyzeColumn,
    ])
    def test_implements(self, proto):
        conn, _ = make()
        assert isinstance(conn, proto)

    def test_analyze_column_accepts_every_protocol_keyword(self):
        params = inspect.signature(ExasolConnector.analyze_column).parameters
        for name in ANALYZE_COLUMN_PARAMS:
            assert name in params

    def test_capabilities(self):
        assert CAPABILITIES.write is False and CAPABILITIES.indexes is False

    def test_entry_point_key(self):
        from importlib.metadata import entry_points

        eps = {ep.name: ep.value for ep in entry_points().select(group="datalic.connectors")}
        assert eps.get("exasol") == "datalic_exasol:ExasolConnector"


class TestParams:
    def test_question_marks_become_quoted_fields(self):
        assert to_pyexasol("SELECT 1 WHERE a = ? AND b = ?", ["x", 2]) == (
            "SELECT 1 WHERE a = {p0} AND b = {p1}", {"p0": "x", "p1": 2})

    def test_no_params_passes_through(self):
        assert to_pyexasol("SELECT '{x}'", None) == ("SELECT '{x}'", None)

    def test_mismatch_and_braces_raise(self):
        with pytest.raises(ValueError):
            to_pyexasol("SELECT ?", [1, 2])
        with pytest.raises(ValueError):
            to_pyexasol("SELECT '{' WHERE a = ?", [1])


class TestExecute:
    async def test_caps_with_limit(self):
        conn, s = make([("FROM t", (["A"], [(i,) for i in range(5)]))])
        res = await conn.execute("SELECT a FROM t ORDER BY a", max_rows=3)
        assert s.calls[-1][0] == "SELECT a FROM t ORDER BY a\nLIMIT 4"
        assert res.truncated and res.row_count == 3

    async def test_sort_and_page(self):
        conn, s = make()
        await conn.execute("SELECT * FROM t", max_rows=5, order_by="A", order_dir="desc", offset=10)
        assert s.calls[-1][0] == 'SELECT * FROM (\nSELECT * FROM t\n) AS DQ ORDER BY "A" DESC LIMIT 6 OFFSET 10'

    async def test_import_refused_before_driver(self):
        conn, s = make()
        with pytest.raises(ReadOnlyQueryError):
            await conn.execute("SELECT * FROM (IMPORT FROM JDBC AT c STATEMENT 'x')")
        assert s.calls == []

    async def test_rollback_after_every_statement_and_failure(self):
        conn, s = make(fail_on="boom")
        await conn.execute("SELECT 1 FROM t")
        with pytest.raises(RuntimeError):
            await conn.execute("SELECT boom FROM t")
        assert s.rollbacks == 2

    async def test_read_rows_sample_counts(self):
        conn, s = make([("COUNT(*)", (["N"], [(4,)]))])
        await conn.read_rows("orders", 10, 20, order_by="ID")
        assert s.calls[-1][0] == 'SELECT * FROM "ANALYST"."ORDERS" ORDER BY "ID" ASC LIMIT 10 OFFSET 20'
        await conn.sample("orders", 2)
        assert s.calls[-1][0] == 'SELECT * FROM "ANALYST"."ORDERS" LIMIT 2'
        assert await conn.count_rows("orders") == 4
        assert await conn.count_query("SELECT * FROM t;") == 4


class TestIntrospection:
    async def test_schemas_tables_views(self):
        conn, _ = make([
            ("EXA_ALL_SCHEMAS", (["SCHEMA_NAME"], [("RETAIL",), ("EXA_STATISTICS",)])),
            ("EXA_ALL_TABLES WHERE", (["TABLE_NAME"], [("ORDERS",)])),
            ("EXA_ALL_VIEWS", (["VIEW_NAME"], [("V1",)])),
        ])
        assert await conn.list_schemas() == ["RETAIL"]
        assert (await conn.list_tables("retail"))[0]["fully_qualified"] == '"RETAIL"."ORDERS"'
        assert (await conn.list_views("retail"))[0]["table_type"] == "VIEW"

    async def test_describe_and_constraints(self):
        cons = (["CONSTRAINT_NAME", "CONSTRAINT_TYPE", "COLUMN_NAME", "REFERENCED_SCHEMA",
                 "REFERENCED_TABLE", "REFERENCED_COLUMN"], [
            ("PK", "PRIMARY KEY", "ID", None, None, None),
            ("FK", "FOREIGN KEY", "CUST", "RETAIL", "CUSTOMERS", "ID")])
        conn, _ = make([
            ("EXA_ALL_COLUMNS", (["COLUMN_NAME", "COLUMN_TYPE", "COLUMN_IS_NULLABLE",
                                  "COLUMN_DEFAULT", "COLUMN_COMMENT", "COLUMN_OBJECT_TYPE"], [
                ("ID", "DECIMAL(18,0)", False, None, None, "TABLE"),
                ("CUST", "DECIMAL(18,0)", True, None, None, "TABLE"),
                ("TS", "TIMESTAMP", True, None, None, "TABLE")])),
            ("EXA_ALL_CONSTRAINT_COLUMNS", cons),
            ("TABLE_ROW_COUNT FROM", (["TABLE_ROW_COUNT"], [(77,)])),
        ])
        res = await conn.describe_table("t")
        by = {c.name: c for c in res.columns}
        assert by["ID"].primary_key and not by["ID"].nullable
        assert by["CUST"].foreign_key == "CUSTOMERS.ID" and by["TS"].data_type == "datetime"
        assert res.row_count == 77
        got = {c.name: c for c in await conn.get_constraints("t")}
        assert got["PK"].kind == CONSTRAINT_PRIMARY_KEY
        assert got["FK"].kind == CONSTRAINT_FOREIGN_KEY and got["FK"].referenced_table == "RETAIL.CUSTOMERS"

    async def test_stats_sessions_slow(self):
        conn, s = make([
            ("EXA_METADATA", (["PARAM_VALUE"], [("8.29.1",)])),
            ("t.TABLE_ROW_COUNT", (["TABLE_ROW_COUNT", "RAW_OBJECT_SIZE", "MEM_OBJECT_SIZE",
                                    "CREATED", "LAST_COMMIT"], [(10, 4096, 1024, None, None)])),
            ("COUNT(*) AS N FROM EXA_ALL_TABLES", (["N"], [(3,)])),
            ("SUM(MEM_OBJECT_SIZE)", (["B"], [(2048,)])),
            ("COUNT(*) AS N FROM EXA_ALL_SESSIONS", (["N"], [(2,)])),
            ("STATUS <> 'IDLE'", (["SESSION_ID", "USER_NAME", "STATUS", "COMMAND_NAME",
                                   "DURATION", "SQL_TEXT", "SCOPE_SCHEMA"],
                                  [(42, "U", "EXECUTE SQL", "SELECT", "000:01:05", "SELECT 1", "R")])),
            ("EXA_DBA_AUDIT_SQL", (["SQL_TEXT", "DURATION", "ROW_COUNT", "COMMAND_NAME"],
                                   [("SELECT 2", 1.5, 3, "SELECT")])),
        ])
        st = await conn.get_table_stats("t")
        assert st.row_count == 10 and st.total_size_bytes == 1024
        db = await conn.get_database_stats()
        assert db.version == "Exasol 8.29.1" and db.table_count == 3 and db.active_connections == 2
        run = await conn.get_running_queries()
        assert run[0].pid == "42" and run[0].duration_ms == 65000.0
        slow = await conn.get_slow_queries(2)
        assert slow[0].avg_time_ms == 1500.0 and s.calls[-1][0].endswith("LIMIT 2")

    async def test_test_connection_false_on_error(self):
        conn, _ = make(fail_on="SELECT 1")
        assert await conn.test_connection() is False


class TestAnalyzeColumn:
    async def test_profile_quotes_value_alias(self):
        conn, s = make([
            ("EXA_ALL_COLUMNS", (["COLUMN_NAME", "COLUMN_TYPE"], [("AMOUNT", "DECIMAL(10,2)")])),
            ('COUNT(*) AS "row_count"', (["ROW_COUNT", "NON_NULL_COUNT", "DISTINCT_COUNT",
                                        "MIN_VAL", "MAX_VAL", "AVG_VAL", "STDDEV_VAL"],
                                       [(10, 9, 3, 1, 5, 2.5, 1.0)])),
            ("GROUP BY", (["value", "CNT"], [("1", 5)])),
        ])
        env = await conn.analyze_column(table="t", column="AMOUNT")
        assert env["inferred_type"] == "numeric" and env["top_values"] == [{"value": "1", "count": 5}]
        topn = next(q for q in s.sqls if "GROUP BY" in q)
        assert 'AS "value", COUNT(*)' in topn and topn.endswith("LIMIT 10")

    async def test_where_clause_guarded(self):
        conn, s = make()
        with pytest.raises(ReadOnlyQueryError):
            await conn.analyze_column(table="t", column="A",
                                      where_clause="A IN (SELECT * FROM (IMPORT FROM JDBC AT c STATEMENT 'x'))")
        assert s.calls == []


class TestAuthoring:
    def test_connector_exposes_guidance(self):
        assert ExasolConnector.authoring_guidance == AUTHORING_GUIDANCE

    def test_guidance_is_brain_not_cage(self):
        for token in ("QoQ", "MoM", "YoY", "EMEA", "APAC", "revenue", "customer",
                      "region", "§", "per doc", "bug-"):
            assert token not in AUTHORING_GUIDANCE
