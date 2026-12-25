"""MySQL-wire engine keys: TiDB, SingleStore, PlanetScale, StarRocks, Doris,
Aurora MySQL.

Each is a thin subclass of MySQLConnector driven by an engine profile. These
tests pin what differs per engine — key, read-guard grammar, read-only
transaction use, plan spelling, version labelling, TLS/port defaults, and
the catalog features switched off — with fake cursors (no server needed).
"""

import asyncio
import ssl

import pytest

from datalic_db_core import (
    DatabaseConnector,
    SupportsExplain,
    SupportsRunningQueries,
    SupportsSlowQueries,
)
from datalic_mysql import (
    AURORA_MYSQL_CAPABILITIES,
    DORIS_CAPABILITIES,
    PLANETSCALE_CAPABILITIES,
    SINGLESTORE_CAPABILITIES,
    STARROCKS_CAPABILITIES,
    TIDB_CAPABILITIES,
    AuroraMySQLConnector,
    DorisConnector,
    MySQLConnector,
    PlanetScaleConnector,
    SingleStoreConnector,
    StarRocksConnector,
    TiDBConnector,
)
from datalic_mysql.authoring import ENGINE_AUTHORING_GUIDANCE
from datalic_mysql.connector import (
    SERVER_FLAVOR_DORIS,
    SERVER_FLAVOR_SINGLESTORE,
    SERVER_FLAVOR_STARROCKS,
    SERVER_FLAVOR_TIDB,
    compose_explain_sql,
    detect_server_flavor,
)
from datalic_mysql.engines import ENGINES, MySQLWireEngine, engine_for
from datalic_mysql.read_guard import enforce_mysql_read_only

ENGINE_CLASSES = {
    "tidb": TiDBConnector,
    "singlestore": SingleStoreConnector,
    "planetscale": PlanetScaleConnector,
    "starrocks": StarRocksConnector,
    "doris": DorisConnector,
    "aurora-mysql": AuroraMySQLConnector,
}
ALL_ENGINES = pytest.mark.parametrize("key", sorted(ENGINE_CLASSES))

CAPS = {
    "tidb": TIDB_CAPABILITIES,
    "singlestore": SINGLESTORE_CAPABILITIES,
    "planetscale": PLANETSCALE_CAPABILITIES,
    "starrocks": STARROCKS_CAPABILITIES,
    "doris": DORIS_CAPABILITIES,
    "aurora-mysql": AURORA_MYSQL_CAPABILITIES,
}


# ---------------------------------------------------------------------------
# Fakes
# ---------------------------------------------------------------------------


class _Cursor:
    def __init__(self, rows, description=None):
        self._rows = rows
        self.description = description
        self.executed: list[str] = []
        self.read_only_transactions = 0

    async def execute(self, sql, params=None):
        if sql == "START TRANSACTION READ ONLY":
            self.read_only_transactions += 1
            return
        self.executed.append(sql)

    async def fetchall(self):
        return list(self._rows)

    async def fetchone(self):
        return self._rows[0] if self._rows else None

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False


class _Conn:
    def __init__(self, cur):
        self._cur = cur
        self.rolled_back = False

    def cursor(self, *args, **kwargs):
        return self._cur

    async def rollback(self):
        self.rolled_back = True

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False


class _Pool:
    def __init__(self, cur):
        self.conn = _Conn(cur)

    def acquire(self):
        return self.conn


def _with_cursor(cls, rows, description=None):
    cur = _Cursor(rows, description)
    conn = cls({"database": "shop"})
    conn._pool = _Pool(cur)  # type: ignore[assignment]
    return conn, cur


# ---------------------------------------------------------------------------
# Identity and profile wiring
# ---------------------------------------------------------------------------


@ALL_ENGINES
def test_database_type_is_the_key(key):
    assert ENGINE_CLASSES[key].database_type == key


@ALL_ENGINES
def test_engine_profile_matches_key(key):
    assert ENGINE_CLASSES[key].ENGINE is ENGINES[key]
    assert ENGINES[key].key == key


@ALL_ENGINES
def test_engine_classes_are_mysql_connectors(key):
    conn = ENGINE_CLASSES[key]({"database": "shop"})
    assert isinstance(conn, MySQLConnector)
    assert isinstance(conn, DatabaseConnector)


def test_engine_for_unknown_key_raises():
    with pytest.raises(ValueError, match="unknown MySQL-wire engine"):
        engine_for("mysql-but-not-really")


def test_engine_for_known_key():
    assert engine_for("tidb").display_name == "TiDB"


def test_mysql_and_mariadb_have_no_engine_profile():
    """The base path (VERSION()-detected flavor) stays untouched for them."""
    assert MySQLConnector.ENGINE is None


# ---------------------------------------------------------------------------
# Capability gate and method gate agree
# ---------------------------------------------------------------------------


@ALL_ENGINES
def test_slow_query_gate_matches_capability(key):
    conn = ENGINE_CLASSES[key]({"database": "shop"})
    assert isinstance(conn, SupportsSlowQueries) is CAPS[key].slow_queries
    assert CAPS[key].slow_queries is ENGINES[key].performance_schema


@ALL_ENGINES
def test_running_query_gate_matches_capability(key):
    conn = ENGINE_CLASSES[key]({"database": "shop"})
    assert isinstance(conn, SupportsRunningQueries) is CAPS[key].running_queries
    assert CAPS[key].running_queries is ENGINES[key].processlist


@ALL_ENGINES
def test_explain_supported_everywhere(key):
    assert isinstance(ENGINE_CLASSES[key]({"database": "shop"}), SupportsExplain)


# ---------------------------------------------------------------------------
# Read-only transaction is used exactly where the engine honours it
# ---------------------------------------------------------------------------


@ALL_ENGINES
def test_execute_wraps_in_read_only_transaction_only_when_supported(key):
    conn, cur = _with_cursor(ENGINE_CLASSES[key], [(1,)], [("n",)])
    resp = asyncio.run(conn.execute("SELECT 1 AS n"))
    assert resp.rows == [{"n": 1}]
    assert resp.database_type == key
    expected = 1 if ENGINES[key].read_only_transaction else 0
    assert cur.read_only_transactions == expected
    assert conn._pool.conn.rolled_back is ENGINES[key].read_only_transaction


def test_tidb_does_not_send_read_only_transaction():
    """TiDB errors on START TRANSACTION READ ONLY unless its no-op switch is
    on; sending it would break every read on a default TiDB cluster."""
    conn, cur = _with_cursor(TiDBConnector, [(1,)], [("n",)])
    asyncio.run(conn.execute("SELECT 1 AS n"))
    assert cur.read_only_transactions == 0
    assert cur.executed == ["SELECT 1 AS n LIMIT 1001"]


@ALL_ENGINES
def test_execute_refuses_writes(key):
    conn, _ = _with_cursor(ENGINE_CLASSES[key], [])
    with pytest.raises(ValueError):
        asyncio.run(conn.execute("DELETE FROM orders"))


@ALL_ENGINES
def test_count_query_refuses_writes(key):
    conn, _ = _with_cursor(ENGINE_CLASSES[key], [])
    with pytest.raises(ValueError):
        asyncio.run(conn.count_query("UPDATE orders SET amount = 0"))


# ---------------------------------------------------------------------------
# Read guard grammar
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("dialect", ["starrocks", "doris", "singlestore", "mysql"])
def test_guard_accepts_reads_in_each_engine_grammar(dialect):
    assert enforce_mysql_read_only("SELECT a FROM t LIMIT 5", dialect=dialect).kind == "SELECT"


@pytest.mark.parametrize("dialect", ["starrocks", "doris", "singlestore"])
def test_guard_refuses_writes_in_each_engine_grammar(dialect):
    with pytest.raises(ValueError):
        enforce_mysql_read_only("INSERT INTO t VALUES (1)", dialect=dialect)


def test_guard_unknown_dialect_raises():
    with pytest.raises(ValueError, match="unknown MySQL-family SQL dialect"):
        enforce_mysql_read_only("SELECT 1", dialect="postgres")


@ALL_ENGINES
def test_connector_parses_with_profile_dialect(key):
    assert ENGINE_CLASSES[key]({})._sql_dialect == ENGINES[key].sql_dialect


# ---------------------------------------------------------------------------
# Plan spelling
# ---------------------------------------------------------------------------


def test_detect_tidb_from_version_string():
    assert detect_server_flavor("8.0.11-TiDB-v7.5.1") == SERVER_FLAVOR_TIDB


def test_plain_mysql_version_still_mysql():
    assert detect_server_flavor("8.0.36-0ubuntu0.22.04.1") == "mysql"


@pytest.mark.parametrize(
    "flavor,analyze,expected",
    [
        (SERVER_FLAVOR_TIDB, False, ("EXPLAIN q", False)),
        (SERVER_FLAVOR_TIDB, True, ("EXPLAIN ANALYZE q", False)),
        (SERVER_FLAVOR_STARROCKS, False, ("EXPLAIN q", False)),
        (SERVER_FLAVOR_STARROCKS, True, ("EXPLAIN ANALYZE q", False)),
        (SERVER_FLAVOR_SINGLESTORE, False, ("EXPLAIN JSON q", True)),
        (SERVER_FLAVOR_DORIS, False, ("EXPLAIN q", False)),
    ],
)
def test_compose_explain_per_engine(flavor, analyze, expected):
    assert compose_explain_sql(flavor, analyze, "q") == expected


@pytest.mark.parametrize("flavor", [SERVER_FLAVOR_SINGLESTORE, SERVER_FLAVOR_DORIS])
def test_explain_analyze_unsupported_raises(flavor):
    with pytest.raises(NotImplementedError):
        compose_explain_sql(flavor, True, "q")


@pytest.mark.parametrize("key", ["singlestore", "doris"])
def test_explain_analyze_capability_off_where_unsupported(key):
    assert CAPS[key].explain_analyze is False


def test_compose_explain_unknown_flavor_raises():
    with pytest.raises(ValueError, match="unknown server flavor"):
        compose_explain_sql("oracle", False, "q")


@pytest.mark.parametrize(
    "key,flavor",
    [("tidb", "tidb"), ("singlestore", "singlestore"),
     ("starrocks", "starrocks"), ("doris", "doris")],
)
def test_flavor_comes_from_profile_without_probing(key, flavor):
    conn, cur = _with_cursor(ENGINE_CLASSES[key], [("5.1.0",)])
    assert asyncio.run(conn.get_server_flavor()) == flavor
    assert cur.executed == []


def test_tidb_text_plan_joins_every_column():
    """TiDB's plan is a table (id, estRows, task, access object, operator
    info); keeping only the first cell dropped the operator details."""
    rows = [("TableReader_5", "10000.00", "root", "", "data:TableFullScan_4")]
    conn, cur = _with_cursor(TiDBConnector, rows)
    result = asyncio.run(conn.explain("SELECT * FROM t"))
    assert result.plan_text == "TableReader_5 | 10000.00 | root |  | data:TableFullScan_4"
    assert cur.executed == ["EXPLAIN SELECT * FROM t"]
    assert cur.read_only_transactions == 0


def test_singlestore_json_plan_parsed():
    conn, _ = _with_cursor(SingleStoreConnector, [('{"plan": [1]}',)])
    result = asyncio.run(conn.explain("SELECT 1"))
    assert result.plan_json == {"plan": [1]}


# ---------------------------------------------------------------------------
# Version labelling
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "key,raw,label,probe",
    [
        ("tidb", "8.0.11-TiDB-v7.5.1", "TiDB 7.5.1", "SELECT VERSION()"),
        ("singlestore", "8.7.12", "SingleStore 8.7.12", "SELECT @@memsql_version"),
        ("planetscale", "8.0.34-Vitess", "PlanetScale 8.0.34", "SELECT VERSION()"),
        ("starrocks", "3.3.5-5e9f8a1", "StarRocks 3.3.5", "SELECT current_version()"),
        ("doris", "Doris version doris-2.1.7-rc03-443e87e203", "Apache Doris 2.1.7",
         "SELECT @@version_comment"),
        ("aurora-mysql", "3.05.2", "Aurora MySQL 3.05.2", "SELECT AURORA_VERSION()"),
    ],
)
def test_version_label(key, raw, label, probe):
    conn, cur = _with_cursor(ENGINE_CLASSES[key], [(raw,)])
    assert asyncio.run(conn.get_version()) == label
    assert cur.executed == [probe]


def test_version_of_a_different_server_is_reported_raw(caplog):
    """A tidb-key connection pointed at plain MySQL must not read 'TiDB'."""
    conn, _ = _with_cursor(TiDBConnector, [("8.0.36",)])
    with caplog.at_level("WARNING"):
        assert asyncio.run(conn.get_version()) == "8.0.36"
    assert "did not identify as TiDB" in caplog.text


def test_label_version_without_pattern():
    engine = MySQLWireEngine(
        key="x", display_name="X", sql_dialect="mysql", explain_flavor="mysql",
        read_only_transaction=True, version_probe=None, version_pattern=None,
        performance_schema=True, processlist=True, default_port=3306,
        tls_default=False,
    )
    assert engine.label_version("1.2") == "X 1.2"
    assert engine.label_version("") == "X"


# ---------------------------------------------------------------------------
# TLS and port defaults
# ---------------------------------------------------------------------------


def test_mysql_default_is_plain():
    assert MySQLConnector({})._ssl_context() is None


@pytest.mark.parametrize("key", ["planetscale", "aurora-mysql"])
def test_hosted_engines_default_to_tls(key):
    ctx = ENGINE_CLASSES[key]({})._ssl_context()
    assert isinstance(ctx, ssl.SSLContext)
    assert ctx.verify_mode == ssl.CERT_REQUIRED


def test_config_turns_tls_off():
    assert PlanetScaleConnector({"ssl": False})._ssl_context() is None
    assert PlanetScaleConnector({"ssl": "disable"})._ssl_context() is None


def test_config_turns_tls_on():
    assert isinstance(TiDBConnector({"ssl": "require"})._ssl_context(), ssl.SSLContext)


def test_unknown_ssl_setting_raises():
    with pytest.raises(ValueError, match="unknown ssl setting"):
        TiDBConnector({"ssl": "sometimes"})._ssl_context()


@pytest.mark.parametrize(
    "key,port", [("tidb", 4000), ("starrocks", 9030), ("doris", 9030),
                 ("singlestore", 3306)],
)
def test_default_ports(key, port):
    assert ENGINES[key].default_port == port


# ---------------------------------------------------------------------------
# Authoring notes
# ---------------------------------------------------------------------------


@ALL_ENGINES
def test_every_engine_carries_its_authoring_note(key):
    assert ENGINE_CLASSES[key].authoring_guidance == ENGINE_AUTHORING_GUIDANCE[key]


def test_authoring_notes_cover_exactly_the_engines():
    assert set(ENGINE_AUTHORING_GUIDANCE) == set(ENGINES)


@pytest.mark.parametrize("key", sorted(ENGINE_AUTHORING_GUIDANCE))
def test_authoring_notes_are_brain_not_cage(key):
    note = ENGINE_AUTHORING_GUIDANCE[key]
    for token in ("QoQ", "MoM", "YoY", "EMEA", "APAC", "revenue", "customer", "orders"):
        assert token not in note


def test_tls_through_an_ssh_tunnel_checks_the_real_host_name() -> None:
    """Through an SSH tunnel aiomysql dials 127.0.0.1; the certificate must still be checked against the real host."""
    ctx = MySQLConnector({"ssl": True, "host": "127.0.0.1", "tls_server_name": "crm.internal.example"})._ssl_context()
    obj = ctx.wrap_bio(ssl.MemoryBIO(), ssl.MemoryBIO(), server_hostname="127.0.0.1")
    assert obj.server_hostname == "crm.internal.example"
