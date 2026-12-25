"""Unit tests for the Db2 connector against a fake driver session."""

from __future__ import annotations

import inspect

import pytest
from datalic_db_core import (
    ANALYZE_COLUMN_PARAMS,
    CONSTRAINT_CHECK,
    CONSTRAINT_FOREIGN_KEY,
    CONSTRAINT_PRIMARY_KEY,
    CONSTRAINT_UNIQUE,
    DatabaseConnector,
    SupportsAnalyzeColumn,
    SupportsConstraints,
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

from datalic_db2 import CAPABILITIES, Db2Connector
from datalic_db2.authoring import AUTHORING_GUIDANCE
from datalic_db2.connector import fold_ident, quote_ident
from datalic_db2.session import build_connection_string

from .fakes import FakeSession


def make(responses=None, fail_on=None, **config):
    session = FakeSession(responses, fail_on=fail_on)
    cfg = {"host": "h", "database": "SAMPLE", "username": "db2inst1", "password": "p", **config}
    return Db2Connector(cfg, session_factory=lambda _cfg: session), session


class TestProtocols:
    @pytest.mark.parametrize("proto", [
        DatabaseConnector, SupportsIndexes, SupportsConstraints, SupportsTableStats,
        SupportsSlowQueries, SupportsRunningQueries, SupportsSample, SupportsRowRead,
        SupportsRowCount, SupportsQueryCount, SupportsAnalyzeColumn,
    ])
    def test_implements(self, proto):
        conn, _ = make()
        assert isinstance(conn, proto)

    def test_analyze_column_accepts_every_protocol_keyword(self):
        params = inspect.signature(Db2Connector.analyze_column).parameters
        for name in ANALYZE_COLUMN_PARAMS:
            assert name in params

    def test_capabilities_are_read_only(self):
        assert CAPABILITIES.write is False
        assert CAPABILITIES.explain is False  # EXPLAIN writes explain tables
        assert CAPABILITIES.slow_queries and CAPABILITIES.running_queries

    def test_entry_point_key(self):
        from importlib.metadata import entry_points

        eps = {ep.name: ep.value for ep in entry_points().select(group="datalic.connectors")}
        assert eps.get("db2") == "datalic_db2:Db2Connector"


class TestIdentifiers:
    def test_default_schema_is_upper_cased_user(self):
        conn, _ = make()
        assert conn._schema == "DB2INST1"

    def test_fold_keeps_mixed_case(self):
        assert fold_ident("orders") == "ORDERS"
        assert fold_ident("Orders") == "Orders"
        assert fold_ident("my table") == "my table"

    def test_quote_rejects_injection(self):
        with pytest.raises(ValueError):
            quote_ident('a"; DROP TABLE t; --')

    def test_connection_string_refuses_keyword_injection(self):
        with pytest.raises(ValueError):
            build_connection_string({"database": "x;SECURITY=NONE", "host": "h"})
        s = build_connection_string({"database": "D", "host": "h", "port": 1, "user": "u",
                                     "password": "p", "ssl": True})
        assert "SECURITY=SSL" in s and "DATABASE=D;" in s


class TestExecute:
    async def test_caps_with_fetch_first_and_reports_truncation(self):
        rows = [(i,) for i in range(5)]
        conn, s = make([("FROM t", (["A"], rows))])
        res = await conn.execute("SELECT a FROM t ORDER BY a", max_rows=3)
        sql, _, max_rows, _ = s.calls[-1]
        assert sql.endswith("\nFETCH FIRST 4 ROWS ONLY")
        assert "ORDER BY a" in sql
        assert max_rows == 4
        assert res.truncated is True and res.row_count == 3
        assert res.rows[0] == {"A": 0}

    async def test_existing_limit_is_not_doubled(self):
        conn, s = make()
        await conn.execute("SELECT a FROM t FETCH FIRST 2 ROWS ONLY", max_rows=10)
        assert s.calls[-1][0] == "SELECT a FROM t FETCH FIRST 2 ROWS ONLY"

    async def test_isolation_suffix_stays_last(self):
        conn, s = make()
        await conn.execute("SELECT a FROM t WITH UR", max_rows=10)
        assert s.calls[-1][0] == "SELECT a FROM t\nFETCH FIRST 11 ROWS ONLY WITH UR"

    async def test_values_is_not_capped_in_sql(self):
        conn, s = make()
        await conn.execute("VALUES 1", max_rows=10)
        assert s.calls[-1][0] == "VALUES 1"
        assert s.calls[-1][2] == 11  # the driver fetch is still capped

    async def test_sort_and_page_wrap(self):
        conn, s = make()
        await conn.execute("SELECT * FROM t", max_rows=50, order_by="Amount",
                           order_dir="desc", offset=100)
        assert s.calls[-1][0] == (
            'SELECT * FROM (\nSELECT * FROM t\n) AS DQ ORDER BY "Amount" DESC '
            "OFFSET 100 ROWS FETCH NEXT 51 ROWS ONLY"
        )

    async def test_unknown_direction_raises(self):
        conn, _ = make()
        with pytest.raises(ValueError):
            await conn.execute("SELECT 1 FROM t", order_by="a", order_dir="sideways")

    async def test_write_is_refused_before_reaching_the_driver(self):
        conn, s = make()
        with pytest.raises(ReadOnlyQueryError):
            await conn.execute("SELECT * FROM FINAL TABLE (INSERT INTO t VALUES (1))")
        assert s.calls == []

    async def test_non_string_query_raises(self):
        conn, _ = make()
        with pytest.raises(ValueError):
            await conn.execute({"q": 1})

    async def test_every_statement_is_rolled_back(self):
        conn, s = make()
        await conn.execute("SELECT 1 FROM t")
        await conn.list_schemas()
        assert s.rollbacks == len(s.calls) == 2

    async def test_rollback_runs_even_when_the_statement_fails(self):
        conn, s = make(fail_on="FROM t")
        with pytest.raises(RuntimeError):
            await conn.execute("SELECT 1 FROM t")
        assert s.rollbacks == 1

    async def test_timeout_is_passed_to_the_driver(self):
        conn, s = make()
        await conn.execute("SELECT 1 FROM t", timeout_seconds=7)
        assert s.calls[-1][3] == 7

    async def test_count_query_wraps_and_keeps_suffix(self):
        conn, s = make([("COUNT(*)", (["N"], [(42,)]))])
        assert await conn.count_query("SELECT a FROM t WITH UR;") == 42
        assert s.calls[-1][0] == "SELECT COUNT(*) AS N FROM (\nSELECT a FROM t\n) AS DQ WITH UR"

    async def test_read_rows_pages(self):
        conn, s = make()
        await conn.read_rows("orders", limit=10, offset=20, order_by="ID")
        assert s.calls[-1][0] == (
            'SELECT * FROM "DB2INST1"."ORDERS" ORDER BY "ID" ASC '
            "OFFSET 20 ROWS FETCH NEXT 10 ROWS ONLY"
        )

    async def test_sample_and_count_rows(self):
        conn, s = make([("COUNT(*)", (["N"], [(7,)]))])
        await conn.sample("orders", limit=3)
        assert 'FROM "DB2INST1"."ORDERS" FETCH FIRST 3 ROWS ONLY' in s.calls[-1][0]
        assert await conn.count_rows("orders") == 7


class TestIntrospection:
    async def test_list_schemas_hides_system(self):
        conn, _ = make([("SYSCAT.SCHEMATA", (["SCHEMANAME"], [
            ("APP",), ("SYSIBM",), ("NULLID",), ("SYSTOOLS",), ("DB2INST1",)]))])
        assert await conn.list_schemas() == ["APP", "DB2INST1"]

    async def test_list_tables_and_views(self):
        conn, s = make([("SYSCAT.TABLES", (["TABNAME", "TYPE"], [("ORDERS", "T"), ("V1", "V")]))])
        tables = await conn.list_tables("app")
        assert tables[0] == {"name": "ORDERS", "schema": "APP",
                             "fully_qualified": '"APP"."ORDERS"', "table_type": "TABLE"}
        assert s.calls[-1][1][0] == "APP"
        assert "T" in s.calls[-1][1] and "V" not in s.calls[-1][1]
        await conn.list_views()
        assert s.calls[-1][1] == ["DB2INST1", "V", "W"]

    async def test_describe_table(self):
        conn, _ = make([
            ("SYSCAT.COLUMNS", (["COLNAME", "TYPENAME", "LENGTH", "SCALE", "NULLS", "DEFAULT",
                                 "KEYSEQ", "REMARKS"], [
                ("ID", "INTEGER", 4, 0, "N", None, 1, None),
                ("AMOUNT", "DECIMAL", 10, 2, "Y", None, None, "money"),
                ("CUST", "VARCHAR", 40, 0, "Y", None, None, None),
                ("V", "DECFLOAT", 16, 0, "Y", None, None, None),
            ])),
            ("SYSCAT.REFERENCES", (["CONSTNAME", "COLNAME", "REFTABSCHEMA", "REFTABNAME",
                                    "REFCOLNAME", "UPDATERULE", "DELETERULE"], [
                ("FK1", "CUST", "APP", "CUSTOMERS", "ID", "A", "C")])),
            ("CARD, TYPE", (["CARD", "TYPE"], [(123, "T")])),
        ])
        res = await conn.describe_table("orders")
        by = {c.name: c for c in res.columns}
        assert by["ID"].primary_key and not by["ID"].nullable
        assert by["AMOUNT"].native_type == "DECIMAL(10,2)"
        assert by["AMOUNT"].data_type == "decimal"
        assert by["CUST"].foreign_key == "CUSTOMERS.ID"
        assert by["V"].data_type == "decimal"
        assert res.row_count == 123 and res.database_type == "db2"

    async def test_constraints(self):
        conn, _ = make([
            ("SYSCAT.TABCONST", (["CONSTNAME", "TYPE", "COLNAME"], [
                ("PK", "P", "ID"), ("UQ", "U", "A"), ("UQ", "U", "B")])),
            ("SYSCAT.REFERENCES", (["CONSTNAME", "COLNAME", "REFTABSCHEMA", "REFTABNAME",
                                    "REFCOLNAME", "UPDATERULE", "DELETERULE"], [
                ("FK", "C", "APP", "P", "ID", "R", "N")])),
            ("SYSCAT.CHECKS", (["CONSTNAME", "TEXT"], [("CK", "A > 0")])),
        ])
        got = {c.name: c for c in await conn.get_constraints("t")}
        assert got["PK"].kind == CONSTRAINT_PRIMARY_KEY
        assert got["UQ"].kind == CONSTRAINT_UNIQUE and got["UQ"].columns == ["A", "B"]
        assert got["FK"].kind == CONSTRAINT_FOREIGN_KEY
        assert got["FK"].referenced_table == "APP.P" and got["FK"].on_delete == "SET NULL"
        assert got["CK"].kind == CONSTRAINT_CHECK and got["CK"].check_clause == "A > 0"

    async def test_indexes_parse_colnames(self):
        conn, _ = make([("SYSCAT.INDEXES", (["INDNAME", "UNIQUERULE", "INDEXTYPE", "COLNAMES"], [
            ("PK_T", "P", "REG ", "+ID"), ("IX", "D", "REG ", "+A-B")]))])
        idx = {i.name: i for i in await conn.get_indexes("t")}
        assert idx["PK_T"].primary and idx["PK_T"].unique
        assert idx["IX"].columns == ["A", "B"] and not idx["IX"].unique

    async def test_table_stats_tolerates_missing_admin_view(self):
        conn, _ = make([("SYSCAT.TABLES", (["CARD", "NPAGES", "FPAGES", "STATS_TIME",
                                            "ALTER_TIME"], [(10, 1, 1, None, None)]))],
                       fail_on="ADMINTABINFO")
        st = await conn.get_table_stats("t")
        assert st.row_count == 10 and st.total_size_bytes is None

    async def test_running_and_slow_queries(self):
        conn, s = make([
            ("MON_GET_ACTIVITY", (["APPLICATION_HANDLE", "STMT", "ACTIVITY_STATE",
                                   "TOTAL_ACT_TIME", "SESSION_AUTH_ID", "CURRENT_SERVER"],
                                  [(7, "SELECT 1", "EXECUTING", 12, "APP ", "SAMPLE ")])),
            ("MON_GET_PKG_CACHE_STMT", (["STMT", "NUM_EXECUTIONS", "STMT_EXEC_TIME",
                                         "ROWS_READ", "ROWS_RETURNED"],
                                        [("SELECT 2", 4, 100, 10, 1)])),
        ])
        run = await conn.get_running_queries()
        assert run[0].pid == "7" and run[0].user == "APP" and run[0].state == "executing"
        slow = await conn.get_slow_queries(limit=5)
        assert slow[0].avg_time_ms == 25.0
        assert "FETCH FIRST 5 ROWS ONLY" in s.calls[-1][0]

    async def test_introspect_scope(self):
        conn, _ = make([("CURRENT SERVER", (["NAME"], [("SAMPLE",)])),
                        ("SYSCAT.SCHEMATA", (["SCHEMANAME"], [("APP",)]))])
        scope = await conn.introspect_scope()
        assert scope["databases"][0]["name"] == "SAMPLE"
        assert scope["databases"][0]["schemas"] == ["APP"]

    async def test_test_connection_false_on_error(self):
        conn, _ = make(fail_on="SYSDUMMY1")
        assert await conn.test_connection() is False

    async def test_disconnect_closes_session(self):
        conn, s = make()
        await conn.connect()
        await conn.disconnect()
        assert s.closed is True


class TestAnalyzeColumn:
    async def test_profile_uses_db2_spellings_and_lowercases_keys(self):
        conn, s = make([
            ("SYSCAT.COLUMNS", (["COLNAME", "TYPENAME"], [("AMOUNT", "DECIMAL")])),
            ("COUNT(*) AS row_count", (["ROW_COUNT", "NON_NULL_COUNT", "DISTINCT_COUNT",
                                        "MIN_VAL", "MAX_VAL", "AVG_VAL", "STDDEV_VAL"],
                                       [(10, 9, 3, 1, 5, 2.5, 1.0)])),
            ("GROUP BY", (["VALUE", "CNT"], [("1", 5)])),
        ])
        env = await conn.analyze_column(table="t", column="AMOUNT", schema="app")
        assert env["row_count"] == 10 and env["null_count"] == 1
        assert env["inferred_type"] == "numeric"
        assert env["top_values"] == [{"value": "1", "count": 5}]
        core = next(q for q in s.sqls if "row_count" in q)
        assert "STDDEV_SAMP" in core and 'FROM "APP"."T"' in core
        topn = next(q for q in s.sqls if "GROUP BY" in q)
        assert topn.endswith("FETCH FIRST 10 ROWS ONLY")

    async def test_where_clause_write_is_refused(self):
        conn, s = make()
        with pytest.raises(ReadOnlyQueryError):
            await conn.analyze_column(
                table="t", column="A",
                where_clause="1=1) UNION SELECT * FROM FINAL TABLE (DELETE FROM t",
            )
        assert s.calls == []


class TestAuthoring:
    def test_connector_exposes_guidance(self):
        assert Db2Connector.authoring_guidance == AUTHORING_GUIDANCE

    def test_guidance_is_brain_not_cage(self):
        """Prompt text must stay free of business-domain vocabulary and doc references."""
        for token in ("QoQ", "MoM", "YoY", "EMEA", "APAC", "revenue", "customer",
                      "region", "§", "per doc", "bug-"):
            assert token not in AUTHORING_GUIDANCE
