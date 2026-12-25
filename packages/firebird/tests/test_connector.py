"""Unit tests for the Firebird connector against a fake driver session."""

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
    SupportsExplain,
    SupportsIndexes,
    SupportsQueryCount,
    SupportsRowCount,
    SupportsRowRead,
    SupportsRunningQueries,
    SupportsSample,
    SupportsTableStats,
)
from datalic_db_core.read_guard import ReadOnlyQueryError

from datalic_firebird import CAPABILITIES, FirebirdConnector
from datalic_firebird.authoring import AUTHORING_GUIDANCE
from datalic_firebird.connector import _type_name, fold_ident
from datalic_firebird.session import build_dsn

from .fakes import FakeSession

COLS = ["NAME", "FTYPE", "SUBTYPE", "FLEN", "FPREC", "FSCALE", "CLEN", "NOTNULL", "DFLT", "DESCR"]


class PlanSession(FakeSession):
    def plan(self, sql):
        self.calls.append((f"PLAN:{sql}", None, None, None))
        return "PLAN (T NATURAL)"


def make(responses=None, fail_on=None, **config):
    session = PlanSession(responses, fail_on=fail_on)
    cfg = {"host": "h", "database": "/db/test.fdb", "username": "SYSDBA", "password": "p", **config}
    return FirebirdConnector(cfg, session_factory=lambda _cfg: session), session


class TestProtocols:
    @pytest.mark.parametrize("proto", [
        DatabaseConnector, SupportsIndexes, SupportsConstraints, SupportsTableStats,
        SupportsRunningQueries, SupportsSample, SupportsRowRead, SupportsRowCount,
        SupportsQueryCount, SupportsAnalyzeColumn, SupportsExplain,
    ])
    def test_implements(self, proto):
        conn, _ = make()
        assert isinstance(conn, proto)

    def test_analyze_column_accepts_every_protocol_keyword(self):
        params = inspect.signature(FirebirdConnector.analyze_column).parameters
        for name in ANALYZE_COLUMN_PARAMS:
            assert name in params

    def test_capabilities(self):
        assert CAPABILITIES.write is False and CAPABILITIES.explain is True
        assert CAPABILITIES.slow_queries is False

    def test_entry_point_key(self):
        from importlib.metadata import entry_points

        eps = {ep.name: ep.value for ep in entry_points().select(group="datalic.connectors")}
        assert eps.get("firebird") == "datalic_firebird:FirebirdConnector"


class TestHelpers:
    def test_dsn(self):
        assert build_dsn({"host": "h", "port": 3051, "database": "/db/x.fdb"}) == "h/3051:/db/x.fdb"
        assert build_dsn({"database": "alias"}) == "alias"
        with pytest.raises(ValueError):
            build_dsn({"host": "h"})

    def test_type_names(self):
        assert _type_name(8, 0, 4, 0, 0, None) == "INTEGER"
        assert _type_name(16, 2, 8, 18, -2, None) == "DECIMAL(18,2)"
        assert _type_name(37, 0, 80, None, 0, 20) == "VARCHAR(20)"
        assert _type_name(261, 1, 8, None, 0, None) == "BLOB SUB_TYPE TEXT"
        assert _type_name(35, 0, 8, None, 0, None) == "TIMESTAMP"

    def test_fold(self):
        assert fold_ident("orders") == "ORDERS" and fold_ident("Orders") == "Orders"


class TestExecute:
    async def test_caps_with_fetch_first(self):
        conn, s = make([("FROM T", (["A"], [(i,) for i in range(5)]))])
        res = await conn.execute("SELECT a FROM T ORDER BY a", max_rows=3)
        assert s.calls[-1][0] == "SELECT a FROM T ORDER BY a\nFETCH FIRST 4 ROWS ONLY"
        assert res.truncated and res.row_count == 3

    async def test_legacy_limit_not_doubled(self):
        conn, s = make()
        await conn.execute("SELECT FIRST 2 a FROM t", max_rows=10)
        assert s.calls[-1][0] == "SELECT FIRST 2 a FROM t"

    async def test_sort_and_page(self):
        conn, s = make()
        await conn.execute("SELECT * FROM t", max_rows=5, order_by="ID", order_dir="desc", offset=10)
        assert s.calls[-1][0] == (
            'SELECT * FROM (\nSELECT * FROM t\n) dq ORDER BY "ID" DESC OFFSET 10 ROWS '
            "FETCH NEXT 6 ROWS ONLY"
        )

    async def test_write_refused_before_driver(self):
        conn, s = make()
        with pytest.raises(ReadOnlyQueryError):
            await conn.execute("SELECT GEN_ID(g, 1) FROM RDB$DATABASE")
        assert s.calls == []

    async def test_every_statement_rolled_back(self):
        conn, s = make()
        await conn.execute("SELECT 1 FROM t")
        await conn.list_tables()
        assert s.rollbacks == 2

    async def test_rollback_on_failure(self):
        conn, s = make(fail_on="FROM t")
        with pytest.raises(RuntimeError):
            await conn.execute("SELECT 1 FROM t")
        assert s.rollbacks == 1

    async def test_read_rows_sample_counts(self):
        conn, s = make([("COUNT(*)", (["N"], [(4,)]))])
        await conn.read_rows("orders", 10, 20, order_by="ID")
        assert s.calls[-1][0] == ('SELECT * FROM "ORDERS" ORDER BY "ID" ASC OFFSET 20 ROWS '
                                  "FETCH NEXT 10 ROWS ONLY")
        await conn.sample("orders", 2)
        assert s.calls[-1][0] == 'SELECT * FROM "ORDERS" FETCH FIRST 2 ROWS ONLY'
        assert await conn.count_rows("orders") == 4
        assert await conn.count_query("SELECT * FROM t;") == 4
        assert s.calls[-1][0] == "SELECT COUNT(*) AS n FROM (\nSELECT * FROM t\n) dq"

    async def test_explain_prepares_only(self):
        conn, s = make()
        res = await conn.explain("SELECT * FROM t")
        assert res.plan_text == "PLAN (T NATURAL)"
        assert s.calls[-1][0] == "PLAN:SELECT * FROM t"
        with pytest.raises(ReadOnlyQueryError):
            await conn.explain("DELETE FROM t")
        with pytest.raises(ValueError):
            await conn.explain("SELECT 1 FROM t", analyze=True)


class TestIntrospection:
    async def test_tables_views_schemas(self):
        conn, s = make([("FROM RDB$RELATIONS", (["NAME"], [("ORDERS   ",)]))])
        assert await conn.list_schemas() == []
        tables = await conn.list_tables("ignored")
        assert tables == [{"name": "ORDERS", "schema": "", "fully_qualified": '"ORDERS"',
                           "table_type": "TABLE"}]
        assert "RDB$VIEW_BLR IS NULL" in s.calls[-1][0]
        await conn.list_views()
        assert "RDB$VIEW_BLR IS NOT NULL" in s.calls[-1][0]

    async def test_describe_table(self):
        conn, _ = make([
            ("RDB$RELATION_FIELDS", (COLS, [
                ("ID", 8, 0, 4, 0, 0, None, 1, None, None),
                ("CUST", 8, 0, 4, 0, 0, None, 0, None, None),
                ("AMOUNT", 16, 2, 8, 18, -2, None, 0, "DEFAULT 0", None),
            ])),
            ("RDB$CONSTRAINT_TYPE IN", (["CNAME", "CTYPE", "COL", "IDX"], [
                ("PK", "PRIMARY KEY", "ID", "RDB$PRIMARY1")])),
            ("RDB$REF_CONSTRAINTS", (["CNAME", "COL", "REF_TABLE", "REF_COL", "UPD", "DEL"], [
                ("FK", "CUST", "CUSTOMERS", "ID", "RESTRICT", "CASCADE")])),
            ("IS_VIEW", (["IS_VIEW"], [(False,)])),
        ])
        res = await conn.describe_table("orders")
        by = {c.name: c for c in res.columns}
        assert by["ID"].primary_key and not by["ID"].nullable
        assert by["CUST"].foreign_key == "CUSTOMERS.ID"
        assert by["AMOUNT"].native_type == "DECIMAL(18,2)" and by["AMOUNT"].default_value == "0"
        assert by["AMOUNT"].data_type == "decimal"

    async def test_constraints(self):
        conn, _ = make([
            ("RDB$CONSTRAINT_TYPE IN", (["CNAME", "CTYPE", "COL", "IDX"], [
                ("PK", "PRIMARY KEY", "ID", "I1"), ("UQ", "UNIQUE", "A", "I2"),
                ("UQ", "UNIQUE", "B", "I2"), ("FK", "FOREIGN KEY", "C", "I3")])),
            ("RDB$REF_CONSTRAINTS", (["CNAME", "COL", "REF_TABLE", "REF_COL", "UPD", "DEL"], [
                ("FK", "C", "P", "ID", "RESTRICT", "SET NULL")])),
            ("RDB$CHECK_CONSTRAINTS", (["CNAME", "SRC"], [("CK", "CHECK (A > 0)")])),
        ])
        got = {c.name: c for c in await conn.get_constraints("t")}
        assert got["PK"].kind == CONSTRAINT_PRIMARY_KEY
        assert got["UQ"].kind == CONSTRAINT_UNIQUE and got["UQ"].columns == ["A", "B"]
        assert got["FK"].kind == CONSTRAINT_FOREIGN_KEY and got["FK"].on_delete == "SET NULL"
        assert got["CK"].kind == CONSTRAINT_CHECK and got["CK"].check_clause == "(A > 0)"

    async def test_indexes(self):
        conn, _ = make([("FROM RDB$INDICES i", (["NAME", "UNIQ", "ITYPE", "COL", "CTYPE"], [
            ("RDB$PRIMARY1", 1, 0, "ID", "PRIMARY KEY"), ("IX", 0, 1, "A", None),
            ("IX", 0, 1, "B", None)]))])
        idx = {i.name: i for i in await conn.get_indexes("t")}
        assert idx["RDB$PRIMARY1"].primary and idx["RDB$PRIMARY1"].unique
        assert idx["IX"].columns == ["A", "B"] and idx["IX"].index_type == "btree desc"

    async def test_stats_and_sessions(self):
        conn, _ = make([
            ("ENGINE_VERSION", (["V"], [("5.0.3",)])),
            ("MON$DATABASE", (["PS", "PAGES"], [(8192, 10)])),
            ("COUNT(*) AS n FROM RDB$RELATIONS", (["N"], [(3,)])),
            ("COUNT(*) AS n FROM MON$ATTACHMENTS", (["N"], [(2,)])),
            ("MON$STATEMENTS", (["PID", "SQL_TEXT", "MS", "USR", "ADDR"],
                                [(9, "SELECT 1", 40, "SYSDBA", "1.2.3.4")])),
            ("COUNT(*) AS n FROM", (["N"], [(5,)])),
            ("RDB$STATISTICS", (["NAME", "SEL"], [("IX", 0.5)])),
        ])
        db = await conn.get_database_stats()
        assert db.version == "Firebird 5.0.3" and db.total_size_bytes == 81920
        assert db.table_count == 3 and db.active_connections == 2
        run = await conn.get_running_queries()
        assert run[0].pid == "9" and run[0].duration_ms == 40.0
        st = await conn.get_table_stats("t")
        assert st.row_count == 5 and st.extra["index_selectivity"] == {"IX": 0.5}

    async def test_test_connection_false_on_error(self):
        conn, _ = make(fail_on="RDB$DATABASE")
        assert await conn.test_connection() is False


class TestAnalyzeColumn:
    async def test_profile_without_schema_qualifier(self):
        conn, s = make([
            ("RDB$RELATION_FIELDS", (COLS, [("AMOUNT", 16, 2, 8, 18, -2, None, 0, None, None)])),
            ('COUNT(*) AS "row_count"', (["ROW_COUNT", "NON_NULL_COUNT", "DISTINCT_COUNT",
                                        "MIN_VAL", "MAX_VAL", "AVG_VAL", "STDDEV_VAL"],
                                       [(10, 8, 2, 1, 5, 2.0, 1.0)])),
            ("GROUP BY", (["VALUE", "CNT"], [("1", 6)])),
        ])
        env = await conn.analyze_column(table="t", column="AMOUNT", schema="whatever")
        assert env["null_count"] == 2 and env["inferred_type"] == "numeric"
        core = next(q for q in s.sqls if "row_count" in q)
        assert 'FROM "T"' in core and "__datalic_no_schema__" not in core
        assert 'AS "row_count"' in core  # ROW_COUNT is reserved in Firebird
        assert "STDDEV_SAMP" in core
        topn = next(q for q in s.sqls if "GROUP BY" in q)
        assert topn.endswith("FETCH FIRST 10 ROWS ONLY") and 'AS "value"' in topn

    async def test_where_clause_guarded(self):
        conn, s = make()
        with pytest.raises(ReadOnlyQueryError):
            await conn.analyze_column(table="t", column="A", where_clause="GEN_ID(g, 1) > 0")
        assert s.calls == []


class TestAuthoring:
    def test_connector_exposes_guidance(self):
        assert FirebirdConnector.authoring_guidance == AUTHORING_GUIDANCE

    def test_guidance_is_brain_not_cage(self):
        for token in ("QoQ", "MoM", "YoY", "EMEA", "APAC", "revenue", "customer",
                      "region", "§", "per doc", "bug-"):
            assert token not in AUTHORING_GUIDANCE
