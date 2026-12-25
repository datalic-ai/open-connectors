"""Unit tests for the SAP HANA connector against a fake driver session."""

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

from datalic_saphana import CAPABILITIES, SapHanaConnector
from datalic_saphana.authoring import AUTHORING_GUIDANCE
from datalic_saphana.session import READ_ONLY_TRANSACTION_SQL, HanaSession

from .fakes import FakeSession


def make(responses=None, fail_on=None, **config):
    session = FakeSession(responses, fail_on=fail_on)
    cfg = {"host": "h", "port": 30015, "username": "analyst", "password": "p", **config}
    return SapHanaConnector(cfg, session_factory=lambda _cfg: session), session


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
        params = inspect.signature(SapHanaConnector.analyze_column).parameters
        for name in ANALYZE_COLUMN_PARAMS:
            assert name in params

    def test_capabilities(self):
        assert CAPABILITIES.write is False and CAPABILITIES.explain is False

    def test_entry_point_key(self):
        from importlib.metadata import entry_points

        eps = {ep.name: ep.value for ep in entry_points().select(group="datalic.connectors")}
        assert eps.get("saphana") == "datalic_saphana:SapHanaConnector"

    def test_default_schema_is_upper_cased_user(self):
        conn, _ = make()
        assert conn._schema == "ANALYST"


class _Cursor:
    def __init__(self, log):
        self.log, self.description = log, [("A",)]

    def execute(self, sql, params=None):
        self.log.append(sql)

    def setquerytimeout(self, n):
        self.log.append(f"timeout={n}")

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


def test_session_opens_every_transaction_read_only():
    raw = _Raw()
    cols, rows = HanaSession(raw).query("SELECT a FROM t", None, 3, 5)
    assert raw.log == [READ_ONLY_TRANSACTION_SQL, "timeout=5", "SELECT a FROM t"]
    assert READ_ONLY_TRANSACTION_SQL == "SET TRANSACTION READ ONLY"
    assert cols == ["A"] and len(rows) == 3


class TestExecute:
    async def test_caps_with_limit_keeps_hint_last(self):
        conn, s = make([("FROM t", (["A"], [(i,) for i in range(5)]))])
        res = await conn.execute("SELECT a FROM t WITH HINT (USE_OLAP_PLAN)", max_rows=3)
        assert s.calls[-1][0] == "SELECT a FROM t\nLIMIT 4 WITH HINT (USE_OLAP_PLAN)"
        assert res.truncated and res.row_count == 3

    async def test_top_counts_as_limit(self):
        conn, s = make()
        await conn.execute("SELECT TOP 2 a FROM t", max_rows=10)
        assert s.calls[-1][0] == "SELECT TOP 2 a FROM t"

    async def test_sort_and_page(self):
        conn, s = make()
        await conn.execute("SELECT * FROM t", max_rows=5, order_by="Amt", order_dir="desc", offset=10)
        assert s.calls[-1][0] == ('SELECT * FROM (\nSELECT * FROM t\n) AS DQ ORDER BY "Amt" DESC '
                                  "LIMIT 6 OFFSET 10")

    async def test_offset_without_cap_uses_limit_null(self):
        conn, s = make()
        await conn.execute("SELECT * FROM t", max_rows=0, offset=3)
        assert s.calls[-1][0].endswith("LIMIT NULL OFFSET 3")

    async def test_write_refused_before_driver(self):
        conn, s = make()
        with pytest.raises(ReadOnlyQueryError):
            await conn.execute("UPSERT t VALUES (1) WITH PRIMARY KEY")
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
        assert s.calls[-1][0] == ('SELECT * FROM "ANALYST"."ORDERS" ORDER BY "ID" ASC '
                                  "LIMIT 10 OFFSET 20")
        await conn.sample("orders", 2)
        assert s.calls[-1][0] == 'SELECT * FROM "ANALYST"."ORDERS" LIMIT 2'
        assert await conn.count_rows("orders") == 4
        assert await conn.count_query("SELECT * FROM t WITH HINT (X)") == 4
        assert s.calls[-1][0] == "SELECT COUNT(*) AS N FROM (\nSELECT * FROM t\n) AS DQ WITH HINT (X)"


class TestIntrospection:
    async def test_schemas_tables_views(self):
        conn, s = make([
            ("SYS.SCHEMAS", (["SCHEMA_NAME"], [("SALES",), ("SYS",), ("_SYS_BIC",), ("SAP_X",)])),
            ("SYS.TABLES", (["TABLE_NAME", "TABLE_TYPE"], [("ORDERS", "COLUMN")])),
            ("SYS.VIEWS", (["VIEW_NAME", "VIEW_TYPE"], [("V", "ROW")])),
        ])
        assert await conn.list_schemas() == ["SALES"]
        assert (await conn.list_tables("sales"))[0] == {
            "name": "ORDERS", "schema": "SALES", "fully_qualified": '"SALES"."ORDERS"',
            "table_type": "COLUMN TABLE"}
        assert (await conn.list_views())[0]["table_type"] == "ROW VIEW"

    async def test_describe_and_constraints(self):
        keys = (["CONSTRAINT_NAME", "COLUMN_NAME", "IS_PRIMARY_KEY", "IS_UNIQUE_KEY",
                 "CHECK_CONDITION"], [
            ("PK", "ID", "TRUE", "TRUE", None), ("UQ", "CODE", "FALSE", "TRUE", None),
            ("CK", None, "FALSE", "FALSE", "AMOUNT >= 0")])
        fks = (["CONSTRAINT_NAME", "COLUMN_NAME", "REFERENCED_SCHEMA_NAME", "REFERENCED_TABLE_NAME",
                "REFERENCED_COLUMN_NAME", "UPDATE_RULE", "DELETE_RULE"], [
            ("FK", "CUST", "SALES", "CUSTOMERS", "ID", "RESTRICT", "CASCADE")])
        conn, _ = make([
            ("SYS.TABLE_COLUMNS", (["COLUMN_NAME", "DATA_TYPE_NAME", "LENGTH", "SCALE",
                                    "IS_NULLABLE", "DEFAULT_VALUE", "COMMENTS", "POSITION"], [
                ("ID", "INTEGER", 10, 0, "FALSE", None, None, 1),
                ("CUST", "INTEGER", 10, 0, "TRUE", None, None, 2),
                ("AMOUNT", "DECIMAL", 10, 2, "TRUE", "0", None, 3),
                ("TS", "SECONDDATE", None, None, "TRUE", None, None, 4),
                ("NOTE", "NVARCHAR", 100, None, "TRUE", None, "free text", 5)])),
            ("SYS.CONSTRAINTS", keys),
            ("SYS.REFERENTIAL_CONSTRAINTS", fks),
            ("SYS.M_TABLES", (["RECORD_COUNT"], [(42,)])),
            ("COUNT(*) AS N FROM SYS.VIEWS", (["N"], [(0,)])),
        ])
        res = await conn.describe_table("orders")
        by = {c.name: c for c in res.columns}
        assert by["ID"].primary_key and not by["ID"].nullable
        assert by["CUST"].foreign_key == "CUSTOMERS.ID"
        assert by["AMOUNT"].native_type == "DECIMAL(10,2)" and by["AMOUNT"].data_type == "decimal"
        assert by["TS"].data_type == "datetime" and by["NOTE"].data_type == "string"
        assert res.row_count == 42
        got = {c.name: c for c in await conn.get_constraints("orders")}
        assert got["PK"].kind == CONSTRAINT_PRIMARY_KEY and got["UQ"].kind == CONSTRAINT_UNIQUE
        assert got["CK"].kind == CONSTRAINT_CHECK and got["CK"].check_clause == "AMOUNT >= 0"
        assert got["FK"].kind == CONSTRAINT_FOREIGN_KEY and got["FK"].on_delete == "CASCADE"

    async def test_indexes_and_stats(self):
        conn, _ = make([
            ("SYS.INDEXES", (["INDEX_NAME", "INDEX_TYPE", "CONSTRAINT", "COLUMN_NAME"], [
                ("_SYS_TREE_1", "CPBTREE", "PRIMARY KEY", "ID"), ("IX", "INVERTED VALUE", None, "A"),
                ("IX", "INVERTED VALUE", None, "B")])),
            ("SYS.M_TABLES", (["RECORD_COUNT", "TABLE_SIZE", "IS_COLUMN_TABLE"], [(10, 2048, "TRUE")])),
        ])
        idx = {i.name: i for i in await conn.get_indexes("t")}
        assert idx["_SYS_TREE_1"].primary and idx["IX"].columns == ["A", "B"]
        st = await conn.get_table_stats("t")
        assert st.row_count == 10 and st.total_size_bytes == 2048 and st.extra["column_store"]

    async def test_database_stats_running_slow(self):
        conn, s = make([
            ("DATABASE_NAME, VERSION", (["DATABASE_NAME", "VERSION"], [("HXE", "2.00.070")])),
            ("SUM(TABLE_SIZE)", (["N", "B"], [(5, 4096)])),
            ("M_CONNECTIONS WHERE", (["N"], [(3,)])),
            ("M_ACTIVE_STATEMENTS", (["CONNECTION_ID", "STMT", "STATEMENT_STATUS", "MS",
                                      "USER_NAME", "CURRENT_SCHEMA_NAME"],
                                     [(200, "SELECT 1", "ACTIVE", 15, "U", "S")])),
            ("M_SQL_PLAN_CACHE", (["STMT", "EXECUTION_COUNT", "TOTAL_EXECUTION_TIME",
                                   "AVG_EXECUTION_TIME", "TOTAL_RESULT_RECORD_COUNT",
                                   "USER_NAME", "SCHEMA_NAME"],
                                  [("SELECT 2", 4, 8000, 2000, 10, "U", "S")])),
        ])
        db = await conn.get_database_stats()
        assert db.database_name == "HXE" and db.table_count == 5 and db.active_connections == 3
        run = await conn.get_running_queries()
        assert run[0].pid == "200" and run[0].state == "active"
        slow = await conn.get_slow_queries(3)
        assert slow[0].avg_time_ms == 2.0 and s.calls[-1][0].endswith("LIMIT 3")

    async def test_test_connection_false_on_error(self):
        conn, _ = make(fail_on="DUMMY")
        assert await conn.test_connection() is False


class TestAnalyzeColumn:
    async def test_profile(self):
        conn, s = make([
            ("SYS.TABLE_COLUMNS", (["COLUMN_NAME", "DATA_TYPE_NAME"], [("AMOUNT", "DECIMAL")])),
            ("COUNT(*) AS row_count", (["ROW_COUNT", "NON_NULL_COUNT", "DISTINCT_COUNT",
                                        "MIN_VAL", "MAX_VAL", "AVG_VAL", "STDDEV_VAL"],
                                       [(10, 9, 3, 1, 5, 2.5, 1.0)])),
            ("GROUP BY", (["VALUE", "CNT"], [("1", 5)])),
        ])
        env = await conn.analyze_column(table="orders", column="AMOUNT", schema="sales")
        assert env["inferred_type"] == "numeric" and env["top_values"] == [{"value": "1", "count": 5}]
        core = next(q for q in s.sqls if "row_count" in q)
        assert '"SALES"."ORDERS"' in core and "STDDEV_SAMP" in core

    async def test_where_clause_guarded(self):
        conn, s = make()
        with pytest.raises(ReadOnlyQueryError):
            await conn.analyze_column(table="t", column="A", where_clause="a = s.NEXTVAL")
        assert s.calls == []


class TestAuthoring:
    def test_connector_exposes_guidance(self):
        assert SapHanaConnector.authoring_guidance == AUTHORING_GUIDANCE

    def test_guidance_is_brain_not_cage(self):
        for token in ("QoQ", "MoM", "YoY", "EMEA", "APAC", "revenue", "customer",
                      "region", "§", "per doc", "bug-"):
            assert token not in AUTHORING_GUIDANCE
