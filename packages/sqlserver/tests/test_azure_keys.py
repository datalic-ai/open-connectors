"""Synapse and Fabric keys on the SQL Server driver (no database needed).

A fake aioodbc pool records every statement so the tests can assert the
T-SQL the Azure subclasses send: ROW_NUMBER paging instead of OFFSET/FETCH
(Synapse dedicated pools reject OFFSET/FETCH), EXPLAIN / SHOWPLAN_XML plans,
COUNT_BIG table stats, and an Entra-auth ODBC connection string.
"""

from __future__ import annotations

import logging
from contextlib import asynccontextmanager

import pytest
from datalic_db_core.read_only import ReadOnlyViolationError
from datalic_db_core.read_guard import ReadOnlyQueryError
from datalic_db_core.read_guard_corpus import BYPASS_ATTEMPTS

from datalic_sqlserver import FabricConnector, SQLServerConnector, SynapseConnector
from datalic_sqlserver.azure import AUTH_MODES


class FakeCursor:
    def __init__(self, pool: "FakePool") -> None:
        self.pool = pool
        self.description = None
        self._rows: list[tuple] = []

    async def execute(self, sql: str, *params) -> None:
        self.pool.sql.append((sql, params))
        cols, rows = self.pool.answer(sql)
        self.description = [(c,) for c in cols] if cols else None
        self._rows = rows

    async def fetchall(self) -> list[tuple]:
        return list(self._rows)

    async def fetchone(self):
        return self._rows[0] if self._rows else None

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False


class FakeConn:
    def __init__(self, pool: "FakePool") -> None:
        self.pool = pool

    def cursor(self) -> FakeCursor:
        return FakeCursor(self.pool)


class FakePool:
    def __init__(self) -> None:
        self.sql: list[tuple[str, tuple]] = []
        self.answers: list[tuple[str, list[str], list[tuple]]] = []

    def on(self, needle: str, cols: list[str], rows: list[tuple]) -> None:
        self.answers.append((needle, cols, rows))

    def answer(self, sql: str):
        for needle, cols, rows in self.answers:
            if needle in sql:
                return cols, rows
        return ["x"], [(1,)]

    @asynccontextmanager
    async def acquire(self):
        yield FakeConn(self)


def _with_pool(cls, **cfg):
    c = cls({"host": "ws.sql.azuresynapse.net", "database": "pool1",
             "client_id": "app-id", "client_secret": "s3cr;et}", **cfg})
    c._pool = FakePool()
    return c


@pytest.fixture(autouse=True)
def _quiet(caplog):
    caplog.set_level(logging.ERROR)


# --- keys / class shape ------------------------------------------------------

def test_keys_and_family_subclassing():
    assert SynapseConnector.database_type == "synapse"
    assert FabricConnector.database_type == "fabric"
    assert issubclass(SynapseConnector, SQLServerConnector)
    assert issubclass(FabricConnector, SQLServerConnector)
    assert "TOP" in SynapseConnector.authoring_guidance


# --- connection string -------------------------------------------------------

def test_service_principal_dsn_is_encrypted_and_brace_quoted():
    dsn = SynapseConnector({"host": "ws.sql.azuresynapse.net", "database": "pool1",
                            "client_id": "app-id", "client_secret": "s3cr;et}"}
                           )._build_connection_string()
    assert "SERVER=tcp:ws.sql.azuresynapse.net,1433" in dsn
    assert "Encrypt=yes" in dsn and "TrustServerCertificate=no" in dsn
    assert "Authentication=ActiveDirectoryServicePrincipal" in dsn
    assert "UID={app-id}" in dsn
    # ; and } in the secret cannot terminate the value or inject a key.
    assert "PWD={s3cr;et}}}" in dsn


def test_sql_login_has_no_authentication_keyword_on_synapse():
    dsn = SynapseConnector({"host": "h", "database": "d", "auth": "sql", "user": "u",
                            "password": "p"})._build_connection_string()
    assert "Authentication=" not in dsn and "UID={u}" in dsn


def test_managed_identity_sends_no_password():
    dsn = FabricConnector({"host": "h", "database": "d", "auth": "entra_managed_identity"}
                          )._build_connection_string()
    assert "Authentication=ActiveDirectoryMsi" in dsn and "PWD=" not in dsn


def test_fabric_refuses_sql_logins():
    with pytest.raises(ValueError, match="does not accept auth='sql'"):
        FabricConnector({"host": "h", "database": "d", "auth": "sql", "user": "u",
                         "password": "p"})._build_connection_string()


def test_unknown_auth_mode_raises():
    with pytest.raises(ValueError, match="unknown auth mode"):
        SynapseConnector({"host": "h", "auth": "kerberos"})._build_connection_string()


def test_missing_host_and_secret_raise():
    with pytest.raises(ValueError, match="requires 'host'"):
        SynapseConnector({"client_id": "a", "client_secret": "b"})._build_connection_string()
    with pytest.raises(ValueError, match="needs a user"):
        SynapseConnector({"host": "h"})._build_connection_string()


def test_host_injection_is_refused():
    with pytest.raises(ValueError):
        SynapseConnector({"host": "h;Database=master", "client_id": "a",
                          "client_secret": "b"})._build_connection_string()


def test_auth_mode_table_is_exhaustive():
    assert set(AUTH_MODES) == {"sql", "entra_password", "entra_service_principal",
                               "entra_managed_identity", "entra_interactive",
                               "entra_integrated"}


# --- query paths -------------------------------------------------------------

@pytest.mark.parametrize("cls", [SynapseConnector, FabricConnector])
async def test_plain_execute_uses_top_and_tags_key(cls):
    c = _with_pool(cls)
    c._pool.on("FROM t", ["a"], [(1,), (2,), (3,)])
    r = await c.execute("SELECT a FROM t", max_rows=2)
    assert c._pool.sql[-1][0] == "SELECT TOP 3 a FROM t"
    assert r.truncated is True and r.database_type == cls.database_type


@pytest.mark.parametrize("cls", [SynapseConnector, FabricConnector])
async def test_paging_uses_row_number_not_offset_fetch(cls):
    c = _with_pool(cls)
    c._pool.on("ROW_NUMBER()", ["a", "__datalic_rn"], [(5, 11), (6, 12)])
    r = await c.execute("SELECT a FROM t;", max_rows=10, order_by="a", order_dir="desc",
                        offset=10)
    sent = c._pool.sql[-1][0]
    assert "OFFSET" not in sent and "FETCH" not in sent
    assert sent == (
        "SELECT TOP (11) * FROM (SELECT _q.*, ROW_NUMBER() OVER (ORDER BY [a] DESC) "
        "AS [__datalic_rn] FROM (SELECT a FROM t) AS _q) AS _p "
        "WHERE [__datalic_rn] > 10 ORDER BY [__datalic_rn]"
    )
    assert r.columns == ["a"] and r.rows == [{"a": 5}, {"a": 6}]
    assert r.query == "SELECT a FROM t;"


async def test_offset_without_sort_uses_select_null_ordering():
    c = _with_pool(SynapseConnector)
    await c.execute("SELECT a FROM t", max_rows=5, offset=5)
    assert "ROW_NUMBER() OVER (ORDER BY (SELECT NULL))" in c._pool.sql[-1][0]


async def test_read_rows_paths():
    c = _with_pool(FabricConnector)
    await c.read_rows("orders", limit=4)
    assert c._pool.sql[-1][0] == "SELECT TOP 4 * FROM [dbo].[orders]"
    await c.read_rows("orders", limit=4, offset=8, order_by="id")
    assert "ROW_NUMBER() OVER (ORDER BY [id] ASC)" in c._pool.sql[-1][0]
    assert "WHERE [__datalic_rn] > 8" in c._pool.sql[-1][0]


@pytest.mark.parametrize("sql", [
    "DELETE FROM t",
    "SELECT * INTO x FROM t",
    "EXEC sp_who",
    "SELECT * FROM OPENROWSET(BULK 'https://lake/x.parquet', FORMAT='PARQUET') AS r",
    "SELECT * FROM OPENQUERY(remote, 'DELETE FROM t')",
])
@pytest.mark.parametrize("cls", [SynapseConnector, FabricConnector])
async def test_writes_and_external_reads_refused_before_sending(cls, sql):
    c = _with_pool(cls)
    with pytest.raises((ReadOnlyViolationError, ReadOnlyQueryError, ValueError)):
        await c.execute(sql)
    with pytest.raises((ReadOnlyViolationError, ReadOnlyQueryError, ValueError)):
        await c.execute(sql, order_by="a", offset=10)
    assert c._pool.sql == []


@pytest.mark.parametrize("sql", BYPASS_ATTEMPTS)
async def test_shared_bypass_corpus_refused_on_paging_path(sql):
    c = _with_pool(SynapseConnector)
    with pytest.raises((ReadOnlyQueryError, ValueError)):
        await c.execute(sql, offset=1)
    assert c._pool.sql == []


async def test_bad_sort_direction():
    c = _with_pool(SynapseConnector)
    with pytest.raises(ValueError, match="unknown sort direction"):
        await c.execute("SELECT 1", order_by="a", order_dir="up")


# --- plans / stats / introspection ------------------------------------------

async def test_synapse_explain_statement_and_refusals():
    c = _with_pool(SynapseConnector)
    c._pool.on("EXPLAIN", ["plan"], [("<dsql_query/>",)])
    r = await c.explain("SELECT a FROM t;")
    assert c._pool.sql[-1][0] == "EXPLAIN SELECT a FROM t"
    assert r.plan_text == "<dsql_query/>"
    with pytest.raises(ValueError, match="EXPLAIN ANALYZE"):
        await c.explain("SELECT 1", analyze=True)
    with pytest.raises(ValueError):
        await c.explain("DROP TABLE t")


async def test_fabric_explain_uses_showplan_xml_and_turns_it_off():
    c = _with_pool(FabricConnector)
    c._pool.on("SELECT a", ["plan"], [("<ShowPlanXML/>",)])
    r = await c.explain("SELECT a FROM t")
    sent = [s for s, _ in c._pool.sql]
    assert sent == ["SET SHOWPLAN_XML ON", "SELECT a FROM t", "SET SHOWPLAN_XML OFF"]
    assert r.plan_text == "<ShowPlanXML/>"


async def test_table_stats_is_exact_count_big():
    c = _with_pool(SynapseConnector)
    c._pool.on("COUNT_BIG", ["n"], [(1234,)])
    s = await c.get_table_stats("orders", schema="sales")
    assert c._pool.sql[-1][0] == "SELECT COUNT_BIG(*) FROM [sales].[orders]"
    assert s.row_count == 1234


async def test_database_stats_skip_unavailable_dmvs():
    c = _with_pool(FabricConnector)
    c._pool.on("@@VERSION", ["v"], [("Microsoft Fabric 12.0",)])
    c._pool.on("DB_NAME()", ["d"], [("wh1",)])
    c._pool.on("INFORMATION_SCHEMA.TABLES", ["n"], [(7,)])
    st = await c.get_database_stats()
    assert (st.database_name, st.table_count, st.database_type) == ("wh1", 7, "fabric")
    assert not any("dm_exec_sessions" in s or "database_files" in s for s, _ in c._pool.sql)


async def test_slow_queries_not_offered():
    with pytest.raises(NotImplementedError):
        await _with_pool(SynapseConnector).get_slow_queries()


async def test_synapse_running_queries_from_pdw_requests():
    c = _with_pool(SynapseConnector)
    c._pool.on("dm_pdw_exec_requests", ["id"], [("QID1", "SELECT 1", "Running", 42.0, "S1")])
    rq = await c.get_running_queries()
    assert rq[0].pid == "QID1" and rq[0].state == "running" and rq[0].duration_ms == 42.0


async def test_catalogs_schemas_views_bind_parameters():
    c = _with_pool(FabricConnector)
    c._pool.on("sys.databases", ["name"], [("lh1",), ("wh1",)])
    c._pool.on("SCHEMATA", ["s"], [("dbo",), ("sales",)])
    c._pool.on("INFORMATION_SCHEMA.VIEWS", ["n"], [("v_orders",)])
    assert await c.list_catalogs() == ["lh1", "wh1"]
    assert await c.list_schemas() == ["dbo", "sales"]
    views = await c.list_views("sales")
    assert views == [{"name": "v_orders", "schema": "sales", "table_type": "VIEW",
                      "fully_qualified": "[sales].[v_orders]"}]
    assert c._pool.sql[-1][1] == ("sales",)


async def test_analyze_column_accepts_schema_keyword():
    c = _with_pool(SynapseConnector)
    c._pool.on("information_schema.columns", ["column_name", "data_type"], [("amt", "int")])
    c._pool.on("COUNT(*) AS row_count",
               ["row_count", "non_null_count", "distinct_count", "min_val", "max_val",
                "avg_val", "stddev_val"], [(4, 4, 2, 1, 9, 5.0, 1.5)])
    env = await c.analyze_column(table="t", column="amt", where_clause=None, top_n=5,
                                 schema="sales")
    assert env["row_count"] == 4 and env["mean"] == 5.0
    core = next(s for s, _ in c._pool.sql if "row_count" in s)
    assert "[sales].[t]" in core
