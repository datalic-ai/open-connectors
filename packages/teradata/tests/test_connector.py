"""Unit tests for the Teradata connector against a fake driver session."""

from __future__ import annotations

import datetime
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
    SupportsDDL,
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

from datalic_teradata import CAPABILITIES, TeradataConnector
from datalic_teradata.authoring import AUTHORING_GUIDANCE
from datalic_teradata.connector import _type_name

from .fakes import FakeSession


def make(responses=None, fail_on=None, **config):
    session = FakeSession(responses, fail_on=fail_on)
    cfg = {"host": "h", "username": "analyst", "password": "p", "database": "sales", **config}
    return TeradataConnector(cfg, session_factory=lambda _cfg: session), session


class TestProtocols:
    @pytest.mark.parametrize("proto", [
        DatabaseConnector, SupportsIndexes, SupportsConstraints, SupportsTableStats,
        SupportsSlowQueries, SupportsRunningQueries, SupportsSample, SupportsRowRead,
        SupportsRowCount, SupportsQueryCount, SupportsAnalyzeColumn, SupportsExplain, SupportsDDL,
    ])
    def test_implements(self, proto):
        conn, _ = make()
        assert isinstance(conn, proto)

    def test_analyze_column_accepts_every_protocol_keyword(self):
        params = inspect.signature(TeradataConnector.analyze_column).parameters
        for name in ANALYZE_COLUMN_PARAMS:
            assert name in params

    def test_capabilities(self):
        assert CAPABILITIES.write is False and CAPABILITIES.explain and CAPABILITIES.ddl

    def test_entry_point_key(self):
        from importlib.metadata import entry_points

        eps = {ep.name: ep.value for ep in entry_points().select(group="datalic.connectors")}
        assert eps.get("teradata") == "datalic_teradata:TeradataConnector"

    def test_type_codes(self):
        assert _type_name("CV", 40, None, None) == "VARCHAR(40)"
        assert _type_name("D ", 8, 12, 2) == "DECIMAL(12,2)"
        assert _type_name("I8", 8, None, None) == "BIGINT"
        assert _type_name("TS", 26, None, None) == "TIMESTAMP"


class TestExecute:
    async def test_caps_with_top(self):
        conn, s = make([("FROM t", (["a"], [(i,) for i in range(5)]))])
        res = await conn.execute("SEL DISTINCT a FROM t ORDER BY a", max_rows=3)
        assert s.calls[-1][0] == "SEL DISTINCT TOP 4 a FROM t ORDER BY a"
        assert res.truncated and res.row_count == 3

    async def test_access_lock_kept_in_front(self):
        conn, s = make()
        await conn.execute("LOCKING ROW FOR ACCESS SELECT a FROM t", max_rows=10)
        assert s.calls[-1][0] == "LOCKING ROW FOR ACCESS SELECT TOP 11 a FROM t"

    async def test_existing_top_sample_qualify_not_capped_in_sql(self):
        conn, s = make()
        for q in ("SELECT TOP 2 a FROM t", "SELECT a FROM t SAMPLE 5",
                  "SELECT a FROM t QUALIFY ROW_NUMBER() OVER (ORDER BY a) <= 3"):
            await conn.execute(q, max_rows=10)
            assert s.calls[-1][0] == q
            assert s.calls[-1][2] == 11

    async def test_sort_and_page_with_qualify_drops_inner_order(self):
        conn, s = make()
        await conn.execute("SELECT a, b FROM t ORDER BY b", max_rows=5, order_by="a",
                           order_dir="desc", offset=10)
        sql = s.calls[-1][0]
        assert "ORDER BY b" not in sql.split(") AS dq")[0]
        assert sql.endswith('QUALIFY ROW_NUMBER() OVER (ORDER BY "a" DESC) BETWEEN 11 AND 16 '
                            'ORDER BY "a" DESC')

    async def test_offset_without_sort_uses_running_sum(self):
        conn, s = make()
        await conn.execute("SELECT a FROM t", max_rows=5, offset=5)
        assert "QUALIFY SUM(1) OVER (ROWS UNBOUNDED PRECEDING) BETWEEN 6 AND 11" in s.calls[-1][0]

    async def test_write_refused_before_driver(self):
        conn, s = make()
        with pytest.raises(ReadOnlyQueryError):
            await conn.execute("DEL FROM t")
        assert s.calls == []

    async def test_rollback_after_every_statement_and_failure(self):
        conn, s = make(fail_on="boom")
        await conn.execute("SELECT 1 FROM t")
        with pytest.raises(RuntimeError):
            await conn.execute("SELECT boom FROM t")
        assert s.rollbacks == 2

    async def test_read_rows_sample_counts(self):
        conn, s = make([("COUNT(*)", (["n"], [(4,)])),
                        ("SELECT ColumnName FROM DBC.ColumnsV", (["ColumnName"], [("id",)]))])
        await conn.read_rows("orders", 10, 20)
        assert s.calls[-1][0] == ('SELECT * FROM "sales"."orders" QUALIFY ROW_NUMBER() OVER '
                                  '(ORDER BY "id") BETWEEN 21 AND 30 ORDER BY "id"')
        await conn.sample("orders", 2)
        assert s.calls[-1][0] == 'SELECT TOP 2 * FROM "sales"."orders"'
        assert await conn.count_rows("orders") == 4
        assert await conn.count_query("SELECT a FROM t ORDER BY a") == 4
        assert "ORDER BY" not in s.calls[-1][0]

    async def test_explain_and_ddl(self):
        conn, s = make([
            ("EXPLAIN", (["Explanation"], [("1) First, we lock",), ("2) Next",)])),
            ("TableKind FROM DBC.TablesV", (["TableKind"], [("T",)])),
            ("SHOW TABLE", (["Request Text"], [("CREATE TABLE x (a INT)\r",)])),
        ])
        plan = await conn.explain("LOCKING ROW FOR ACCESS SELECT * FROM t;")
        assert plan.plan_text.startswith("1)")
        assert s.calls[0][0] == "EXPLAIN LOCKING ROW FOR ACCESS SELECT * FROM t"
        assert (await conn.get_ddl("x")).startswith("CREATE TABLE x")
        assert s.calls[-1][0] == 'SHOW TABLE "sales"."x"'
        with pytest.raises(ReadOnlyQueryError):
            await conn.explain("DEL FROM t")


class TestIntrospection:
    async def test_schemas_and_tables(self):
        conn, s = make([
            ("DBC.DatabasesV", (["DatabaseName"], [("DBC",), ("sales ",), ("SYSLIB",)])),
            ("FROM DBC.TablesV WHERE DatabaseName = ? AND TableKind IN",
             (["DatabaseName", "TableName"], [("sales", "orders")])),
        ])
        assert await conn.list_schemas() == ["sales"]
        assert (await conn.list_tables())[0] == {
            "name": "orders", "schema": "sales", "fully_qualified": '"sales"."orders"',
            "table_type": "TABLE"}
        assert s.calls[-1][1] == ["sales", "T", "O", "Q"]
        await conn.list_views("other")
        assert s.calls[-1][1] == ["other", "V"]

    async def test_describe_constraints_indexes(self):
        idx = (["IndexNumber", "IndexName", "IndexType", "UniqueFlag", "ColumnName",
                "ColumnPosition"], [(1, None, "K", "Y", "id", 1), (2, "ix_b", "S", "N", "b", 1)])
        conn, _ = make([
            ("DBC.ColumnsV", (["ColumnName", "ColumnType", "ColumnLength", "DecimalTotalDigits",
                               "DecimalFractionalDigits", "Nullable", "DefaultValue",
                               "CommentString"], [
                ("id", "I ", 4, None, None, "N", None, None),
                ("b", "CV", 20, None, None, "Y", None, None),
                ("amt", "D ", 8, 10, 2, "Y", "0", None)])),
            ("DBC.IndicesV", idx),
            ("All_RI_ChildrenV", (["IndexName", "ChildKeyColumn", "ParentDB", "ParentTable",
                                   "ParentKeyColumn"], [("fk_b", "b", "sales", "p", "code")])),
            ("TableKind FROM DBC.TablesV", (["TableKind"], [("T",)])),
            ("Table_LevelConstraintsV", (["ConstraintName", "ConstraintText"],
                                         [("ck", "CHECK (amt >= 0)")])),
        ])
        res = await conn.describe_table("t")
        by = {c.name: c for c in res.columns}
        assert by["id"].primary_key and not by["id"].nullable
        assert by["b"].foreign_key == "p.code" and by["amt"].data_type == "decimal"
        got = {c.name: c for c in await conn.get_constraints("t")}
        assert got["PK_1"].kind == CONSTRAINT_PRIMARY_KEY
        assert got["fk_b"].kind == CONSTRAINT_FOREIGN_KEY and got["ck"].kind == CONSTRAINT_CHECK
        indexes = await conn.get_indexes("t")
        assert [i.index_type for i in indexes] == ["primary key", "secondary"]

    async def test_stats_sessions_slow(self):
        t0 = datetime.datetime(2026, 1, 1, 0, 0, 0)
        conn, s = make([
            ("DBC.DBCInfoV", (["InfoData"], [("17.20.03.01",)])),
            ("DBC.TableSizeV", (["b", "peak"], [(4096, 8192)])),
            ("DBC.StatsV", (["rc", "ts"], [(50, None)])),
            ("DBC.DiskSpaceV", (["b"], [(1 << 20,)])),
            ("COUNT(*) AS n FROM DBC.TablesV", (["n"], [(9,)])),
            ("COUNT(*) AS n FROM DBC.SessionInfoV", (["n"], [(4,)])),
            ("FROM DBC.SessionInfoV ORDER", (["SessionNo", "UserName", "DefaultDataBase",
                                             "LogonSource"], [(1001, "u", "sales", "x")])),
            ("DBC.QryLogV", (["QueryText", "StartTime", "FirstRespTime", "NumResultRows",
                              "UserName", "DefaultDatabase"],
                             [("SEL 1", t0, t0 + datetime.timedelta(seconds=2), 1, "u", "sales")])),
        ])
        st = await conn.get_table_stats("t")
        assert st.row_count == 50 and st.total_size_bytes == 4096
        db = await conn.get_database_stats()
        assert db.version == "Teradata 17.20.03.01" and db.table_count == 9
        assert db.active_connections == 4
        assert (await conn.get_running_queries())[0].pid == "1001"
        slow = await conn.get_slow_queries(2)
        assert slow[0].avg_time_ms == 2000.0 and s.calls[-1][0].startswith("SELECT TOP 2 ")

    async def test_test_connection_false_on_error(self):
        conn, _ = make(fail_on="SELECT 1")
        assert await conn.test_connection() is False


class TestAnalyzeColumn:
    async def test_profile_quotes_value_alias_and_trims(self):
        conn, s = make([
            ("ColumnName, ColumnType FROM", (["ColumnName", "ColumnType"], [("k", "CV")])),
            ('COUNT(*) AS "row_count"', (["row_count", "non_null_count", "distinct_count",
                                        "min_val", "max_val"], [(10, 10, 5, "a", "e")])),
            ("GROUP BY", (["value", "cnt"], [(c, 2) for c in "abcde"])),
        ])
        env = await conn.analyze_column(table="t", column="k", top_n=2)
        assert len(env["top_values"]) == 2
        topn = next(q for q in s.sqls if "GROUP BY" in q)
        assert 'AS "value", COUNT(*)' in topn and "LIMIT" not in topn

    async def test_where_clause_guarded(self):
        conn, s = make()
        with pytest.raises(ReadOnlyQueryError):
            await conn.analyze_column(
                table="t", column="a",
                where_clause="a IN (SELECT SYSLIB.AbortSessions(1, '*', 0, 'Y', 'Y'))",
            )
        assert s.calls == []


class TestAuthoring:
    def test_connector_exposes_guidance(self):
        assert TeradataConnector.authoring_guidance == AUTHORING_GUIDANCE

    def test_guidance_is_brain_not_cage(self):
        for token in ("QoQ", "MoM", "YoY", "EMEA", "APAC", "revenue", "customer",
                      "region", "§", "per doc", "bug-"):
            assert token not in AUTHORING_GUIDANCE
