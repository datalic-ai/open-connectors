"""Unit tests for the Informix connector against a fake driver session."""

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

from datalic_informix import CAPABILITIES, InformixConnector
from datalic_informix.authoring import AUTHORING_GUIDANCE
from datalic_informix.connector import _native_type, fold_ident, quote_ident
from datalic_informix.session import build_connection_string

from .fakes import FakeSession

META = ("FROM systables WHERE tabname", (
    ["tabid", "tabtype", "nrows", "npused", "rowsize", "created"],
    [(101, "T", 3.0, 2, 40, None)]))


def make(responses=None, fail_on=None, **config):
    session = FakeSession(responses, fail_on=fail_on)
    cfg = {"host": "h", "database": "stores", "username": "Informix", "password": "p", **config}
    return InformixConnector(cfg, session_factory=lambda _cfg: session), session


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
        params = inspect.signature(InformixConnector.analyze_column).parameters
        for name in ANALYZE_COLUMN_PARAMS:
            assert name in params

    def test_capabilities_are_read_only(self):
        assert CAPABILITIES.write is False and CAPABILITIES.explain is False

    def test_entry_point_key(self):
        from importlib.metadata import entry_points

        eps = {ep.name: ep.value for ep in entry_points().select(group="datalic.connectors")}
        assert eps.get("informix") == "datalic_informix:InformixConnector"


class TestIdentifiers:
    def test_default_schema_is_lower_cased_user(self):
        conn, _ = make()
        assert conn._schema == "informix"

    def test_plain_names_unquoted_others_quoted(self):
        assert quote_ident("orders") == "orders"
        assert quote_ident("my col") == '"my col"'
        assert fold_ident("Orders") == "orders"

    def test_native_types_decode_coltype(self):
        assert _native_type(2 + 256, 4) == "INTEGER"
        assert _native_type(13, 40) == "VARCHAR(40)"
        assert _native_type(5, 10 * 256 + 2) == "DECIMAL(10,2)"
        assert _native_type(10, 3594) == "DATETIME"

    def test_drda_port_default_and_injection(self):
        assert "PORT=9089;" in build_connection_string({"database": "d", "host": "h"})
        with pytest.raises(ValueError):
            build_connection_string({"database": "d;PROTOCOL=X", "host": "h"})


class TestExecute:
    async def test_caps_with_select_first(self):
        conn, s = make([("FROM t", (["a"], [(i,) for i in range(5)]))])
        res = await conn.execute("select a FROM t ORDER BY a", max_rows=3)
        assert s.calls[-1][0] == "SELECT FIRST 4 a FROM t ORDER BY a"
        assert res.truncated is True and res.row_count == 3

    async def test_existing_first_is_not_doubled(self):
        conn, s = make()
        await conn.execute("SELECT FIRST 2 a FROM t", max_rows=10)
        assert s.calls[-1][0] == "SELECT FIRST 2 a FROM t"

    async def test_union_is_capped_by_the_driver_only(self):
        conn, s = make()
        await conn.execute("SELECT a FROM t UNION SELECT a FROM u", max_rows=10)
        assert s.calls[-1][0] == "SELECT a FROM t UNION SELECT a FROM u"
        assert s.calls[-1][2] == 11

    async def test_sort_and_page_wrap(self):
        conn, s = make()
        await conn.execute("SELECT * FROM t;", max_rows=50, order_by="amount",
                           order_dir="desc", offset=100)
        assert s.calls[-1][0] == (
            "SELECT SKIP 100 FIRST 51 * FROM (\nSELECT * FROM t\n) dq ORDER BY amount DESC"
        )

    async def test_write_is_refused_before_reaching_the_driver(self):
        conn, s = make()
        with pytest.raises(ReadOnlyQueryError):
            await conn.execute("SELECT * FROM t INTO TEMP x")
        assert s.calls == []

    async def test_unknown_direction_raises(self):
        conn, _ = make()
        with pytest.raises(ValueError):
            await conn.execute("SELECT 1 FROM t", order_by="a", order_dir="up")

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

    async def test_read_rows_count_and_sample(self):
        conn, s = make([("COUNT(*)", (["n"], [(9,)]))])
        await conn.read_rows("orders", limit=10, offset=20, order_by="id")
        assert s.calls[-1][0] == "SELECT SKIP 20 FIRST 10 * FROM informix.orders ORDER BY id ASC"
        await conn.sample("orders", 3)
        assert s.calls[-1][0] == "SELECT FIRST 3 * FROM informix.orders"
        assert await conn.count_rows("orders") == 9
        assert await conn.count_query("SELECT * FROM t") == 9
        assert s.calls[-1][0] == "SELECT COUNT(*) AS n FROM (\nSELECT * FROM t\n) dq"


class TestIntrospection:
    async def test_list_schemas_and_tables(self):
        conn, s = make([
            ("DISTINCT owner", (["owner"], [("informix ",), ("app",)])),
            ("SELECT tabname, tabtype", (["tabname", "tabtype"], [("orders", "T")])),
        ])
        assert await conn.list_schemas() == ["informix", "app"]
        tables = await conn.list_tables("APP")
        assert tables == [{"name": "orders", "schema": "app",
                           "fully_qualified": "app.orders", "table_type": "TABLE"}]
        assert s.calls[-1][1] == [100, "app", "T", "S", "P", "E"]

    async def test_describe_table_with_keys(self):
        parts = [f"part{i}" for i in range(1, 17)]
        conn, _ = make([
            META,
            ("SELECT colno, colname, coltype", (["colno", "colname", "coltype", "collength"], [
                (1, "id", 2 + 256, 4), (2, "cust", 2, 4), (3, "amount", 5, 10 * 256 + 2)])),
            ("FROM sysconstraints c JOIN sysindexes", (
                ["constrid", "constrname", "constrtype", *parts], [
                    (1, "pk_t", "P", 1, *([0] * 15)), (2, "fk_t", "R", 2, *([0] * 15))])),
            ("FROM sysreferences", (["constrid", "updrule", "delrule", "ptabname", "powner",
                                     "ptabid", "pidx"], [(2, "R", "C", "customers", "app",
                                                          102, "pk_c")])),
            ("SELECT colno, colname FROM syscolumns", (["colno", "colname"], [(1, "cid")])),
            ("FROM sysindexes WHERE idxname", (parts, [(1, *([0] * 15))])),
            ("sysdefaults", (["colno", "default"], [])),
        ])
        res = await conn.describe_table("t")
        by = {c.name: c for c in res.columns}
        assert by["id"].primary_key and not by["id"].nullable
        assert by["cust"].foreign_key == "customers.cid"
        assert by["amount"].data_type == "decimal"
        assert res.row_count == 3

    async def test_constraints(self):
        parts = [f"part{i}" for i in range(1, 17)]
        conn, _ = make([
            META,
            ("SELECT colno, colname FROM syscolumns", (["colno", "colname"], [(1, "a"), (2, "b")])),
            ("FROM sysconstraints c JOIN sysindexes", (
                ["constrid", "constrname", "constrtype", *parts], [
                    (1, "pk", "P", 1, *([0] * 15)), (3, "uq", "U", 1, 2, *([0] * 14))])),
            ("syschecks", (["constrname", "seqno", "checktext"],
                           [("ck", 0, "(a > 0"), ("ck", 1, ")")])),
        ])
        got = {c.name: c for c in await conn.get_constraints("t")}
        assert got["pk"].kind == CONSTRAINT_PRIMARY_KEY
        assert got["uq"].kind == CONSTRAINT_UNIQUE and got["uq"].columns == ["a", "b"]
        assert got["ck"].kind == CONSTRAINT_CHECK and got["ck"].check_clause == "(a > 0)"
        assert CONSTRAINT_FOREIGN_KEY not in {c.kind for c in got.values()}

    async def test_indexes(self):
        parts = [f"part{i}" for i in range(1, 17)]
        conn, _ = make([
            META,
            ("SELECT colno, colname FROM syscolumns", (["colno", "colname"], [(1, "a"), (2, "b")])),
            ("FROM sysindexes i", (["idxname", "idxtype", "clustered", "constrtype", *parts], [
                ("ix", "D", "C", None, 1, -2, *([0] * 14))])),
        ])
        idx = await conn.get_indexes("t")
        assert idx[0].columns == ["a", "b"] and idx[0].index_type == "clustered"

    async def test_missing_table_returns_empty(self):
        conn, _ = make()
        assert await conn.get_indexes("nope") == []
        assert (await conn.describe_table("nope")).columns == []

    async def test_stats_sessions_slow(self):
        conn, s = make([
            META,
            ("DBINFO", (["v"], [("IBM Informix Dynamic Server Version 14.10",)])),
            ("COUNT(*) AS n FROM systables", (["n"], [(4,)])),
            ("COUNT(*) AS n FROM sysmaster:syssessions", (["n"], [(2,)])),
            ("syssqlstat", (["sid", "username", "sqs_dbname", "sqs_statement"],
                            [(5, "app", "stores", "SELECT 1")])),
            ("syssqltrace", (["sql_statement", "sql_executions", "sql_totaltime", "sql_avgtime",
                              "sql_actualrows", "sql_database"],
                             [("SELECT 2", 2, 1.0, 0.5, 10, "stores")])),
        ])
        st = await conn.get_table_stats("t")
        assert st.row_count == 3 and st.total_size_bytes == 4096
        db = await conn.get_database_stats()
        assert db.table_count == 4 and db.active_connections == 2
        assert (await conn.get_running_queries())[0].pid == "5"
        slow = await conn.get_slow_queries(3)
        assert slow[0].avg_time_ms == 500.0 and "SELECT FIRST 3" in s.calls[-1][0]

    async def test_test_connection_false_on_error(self):
        conn, _ = make(fail_on="systables")
        assert await conn.test_connection() is False


class TestAnalyzeColumn:
    async def test_profile_and_top_values(self):
        conn, s = make([
            ("SELECT c.colname, c.coltype", (["colname", "coltype"], [("amount", 5)])),
            ("COUNT(*) AS row_count", (["row_count", "non_null_count", "distinct_count",
                                        "min_val", "max_val", "avg_val", "stddev_val"],
                                       [(10, 10, 12, 1, 5, 2.5, 1.0)])),
            ("GROUP BY", (["value", "cnt"], [(str(i), 1) for i in range(12)])),
        ])
        env = await conn.analyze_column(table="t", column="AMOUNT", top_n=2)
        assert env["inferred_type"] == "numeric"
        core = next(q for q in s.sqls if "row_count" in q)
        assert "STDEV(amount)" in core and "FROM informix.t" in core

    async def test_top_values_are_trimmed_to_top_n(self):
        conn, _ = make([
            ("SELECT c.colname, c.coltype", (["colname", "coltype"], [("k", 13)])),
            ("COUNT(*) AS row_count", (["row_count", "non_null_count", "distinct_count",
                                        "min_val", "max_val"], [(10, 10, 5, "a", "e")])),
            ("GROUP BY", (["value", "cnt"], [(c, 2) for c in "abcde"])),
        ])
        env = await conn.analyze_column(table="t", column="k", top_n=2)
        assert len(env["top_values"]) == 2

    async def test_where_clause_write_is_refused(self):
        conn, s = make()
        with pytest.raises(ReadOnlyQueryError):
            await conn.analyze_column(table="t", column="a",
                                      where_clause="a IN (SELECT s.NEXTVAL FROM u)")
        assert s.calls == []


class TestAuthoring:
    def test_connector_exposes_guidance(self):
        assert InformixConnector.authoring_guidance == AUTHORING_GUIDANCE

    def test_guidance_is_brain_not_cage(self):
        for token in ("QoQ", "MoM", "YoY", "EMEA", "APAC", "revenue", "customer",
                      "region", "§", "per doc", "bug-"):
            assert token not in AUTHORING_GUIDANCE
