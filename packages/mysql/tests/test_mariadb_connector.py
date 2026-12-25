"""MariaDB connector-key tests.

The mariadb key is a thin subclass of MySQLConnector (one-repo-many-keys,
like Presto/Athena on the Trino connector). These tests run the shared
connector behavior parametrized over BOTH classes, then pin the
MariaDB-specific parts: server-flavor detection, flavor-gated plan-SQL
composition, and the MariaDB-flavored get_version().
"""

import asyncio

import pytest

from datalic_db_core import (
    DatabaseConnector,
    SupportsDDL,
    SupportsExplain,
    SupportsIndexes,
    SupportsRunningQueries,
    SupportsSample,
    SupportsSlowQueries,
    SupportsTableStats,
)
from datalic_mysql import MariaDBConnector, MySQLConnector
from datalic_mysql.connector import (
    SERVER_FLAVOR_MARIADB,
    SERVER_FLAVOR_MYSQL,
    compose_explain_sql,
    detect_server_flavor,
)

BOTH_CLASSES = pytest.mark.parametrize(
    "cls", [MySQLConnector, MariaDBConnector], ids=["mysql", "mariadb"]
)


# ---------------------------------------------------------------------------
# Fakes — cursor/pool that record executed SQL and serve canned rows
# ---------------------------------------------------------------------------


class _FakeCursor:
    def __init__(self, rows, description=None):
        self._rows = rows
        self.description = description
        self.executed: list[tuple] = []

    async def execute(self, sql, params=None):
        if sql == "START TRANSACTION READ ONLY":
            self.read_only_transactions = getattr(self, "read_only_transactions", 0) + 1
            return
        self.executed.append((sql, params))

    async def fetchall(self):
        return list(self._rows)

    async def fetchone(self):
        return self._rows[0] if self._rows else None

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False


class _FakeConn:
    def __init__(self, cursor):
        self._cur = cursor

    def cursor(self, *args, **kwargs):
        return self._cur

    async def rollback(self):
        # Every read runs in START TRANSACTION READ ONLY and ends in ROLLBACK.
        self.rolled_back = True

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False


class _FakePool:
    def __init__(self, cursor):
        self._conn = _FakeConn(cursor)

    def acquire(self):
        return self._conn


# ---------------------------------------------------------------------------
# Shared behavior, parametrized over both connector keys
# ---------------------------------------------------------------------------


class TestBothClassesProtocolCompliance:
    @BOTH_CLASSES
    def test_is_database_connector(self, cls):
        assert isinstance(cls({"database": "test"}), DatabaseConnector)

    @BOTH_CLASSES
    @pytest.mark.parametrize(
        "protocol",
        [
            SupportsExplain,
            SupportsIndexes,
            SupportsSlowQueries,
            SupportsRunningQueries,
            SupportsTableStats,
            SupportsDDL,
            SupportsSample,
        ],
    )
    def test_supports_protocols(self, cls, protocol):
        assert isinstance(cls({"database": "test"}), protocol)


class TestBothClassesInit:
    @BOTH_CLASSES
    def test_database_stored(self, cls):
        assert cls({"database": "mydb"})._database == "mydb"

    @BOTH_CLASSES
    def test_pool_initially_none(self, cls):
        assert cls({"database": "test"})._pool is None

    @BOTH_CLASSES
    def test_config_preserved(self, cls):
        cfg = {"database": "mydb", "host": "remotehost", "port": 3307}
        assert cls(cfg).config is cfg

    def test_database_type_per_key(self):
        assert MySQLConnector({"database": "t"}).database_type == "mysql"
        assert MariaDBConnector({"database": "t"}).database_type == "mariadb"


class TestBothClassesRegistry:
    @BOTH_CLASSES
    def test_create_from_registry(self, cls):
        from datalic_db_core import ConnectorRegistry

        key = cls.database_type
        ConnectorRegistry.reset()
        ConnectorRegistry.register(key, cls)
        assert ConnectorRegistry.is_available(key)
        instance = ConnectorRegistry.create(key, {"database": "mydb"})
        assert isinstance(instance, cls)


class TestBothClassesQuoting:
    @BOTH_CLASSES
    def test_sample_uses_backticks(self, cls):
        captured: list[str] = []

        class _Fake(cls):
            async def execute(self, query, max_rows=1000):  # type: ignore[override]
                captured.append(query)
                return None

        asyncio.run(_Fake({"database": "test"}).sample("categories", limit=1000))
        assert captured == ["SELECT * FROM `categories` LIMIT 1000"]

    @BOTH_CLASSES
    def test_list_tables_fully_qualified_backticks(self, cls):
        conn = cls({"database": "analytics"})
        conn._pool = _FakePool(_FakeCursor([("orders",)]))  # type: ignore[assignment]
        items = asyncio.run(conn.list_tables())
        assert items == [
            {
                "name": "orders",
                "schema": "analytics",
                "fully_qualified": "`analytics`.`orders`",
            }
        ]


class TestBothClassesExecute:
    @BOTH_CLASSES
    def test_execute_response_carries_own_database_type(self, cls):
        """QueryResponse.database_type must match the connector key.

        The base class used to hardcode database_type="mysql"; a
        mariadb-key connection would have mislabeled every result.
        """
        cur = _FakeCursor([(1,)], description=[("n",)])
        conn = cls({"database": "test"})
        conn._pool = _FakePool(cur)  # type: ignore[assignment]
        resp = asyncio.run(conn.execute("SELECT 1 AS n"))
        assert resp.database_type == cls.database_type
        assert resp.rows == [{"n": 1}]

    @BOTH_CLASSES
    def test_execute_refuses_writes(self, cls):
        conn = cls({"database": "test"})
        with pytest.raises(ValueError):
            asyncio.run(conn.execute("DELETE FROM orders"))

    @BOTH_CLASSES
    def test_describe_table_carries_own_database_type(self, cls):
        cur = _FakeCursor([])
        conn = cls({"database": "test"})
        conn._pool = _FakePool(cur)  # type: ignore[assignment]
        schema = asyncio.run(conn.describe_table("orders"))
        assert schema.database_type == cls.database_type


# ---------------------------------------------------------------------------
# Server-flavor detection
# ---------------------------------------------------------------------------


class TestDetectServerFlavor:
    @pytest.mark.parametrize(
        "version",
        [
            "8.0.36",
            "8.0.36-0ubuntu0.22.04.1",
            "5.7.44-log",
        ],
    )
    def test_mysql_strings(self, version):
        assert detect_server_flavor(version) == SERVER_FLAVOR_MYSQL

    @pytest.mark.parametrize(
        "version",
        [
            "11.4.2-MariaDB-ubu2404",
            "10.6.16-MariaDB-log",
            # Replication-compat prefix some builds/proxies report.
            "5.5.5-10.6.16-MariaDB",
            "11.8.0-mariadb",
        ],
    )
    def test_mariadb_strings(self, version):
        assert detect_server_flavor(version) == SERVER_FLAVOR_MARIADB

    @pytest.mark.parametrize("version", ["", "Unknown", "PostgreSQL 16.1", None])
    def test_unknown_flavor_raises(self, version):
        """Unrecognized servers must raise, never default to MySQL 8 —
        flavor gates SQL composition and a silent default would send
        MySQL-only syntax to an unknown server."""
        with pytest.raises(ValueError, match="unknown MySQL-family server flavor"):
            detect_server_flavor(version)

    def test_connector_caches_flavor(self):
        conn = MariaDBConnector({"database": "test"})
        cur = _FakeCursor([("11.4.2-MariaDB-ubu2404",)])
        conn._pool = _FakePool(cur)  # type: ignore[assignment]
        assert asyncio.run(conn.get_server_flavor()) == SERVER_FLAVOR_MARIADB
        cur._rows = []  # a second call must not hit the server again
        assert asyncio.run(conn.get_server_flavor()) == SERVER_FLAVOR_MARIADB
        assert len(cur.executed) == 1


# ---------------------------------------------------------------------------
# Flavor-gated plan-SQL (JSON) composition
# ---------------------------------------------------------------------------


class TestComposeExplainSql:
    def test_mysql_analyze_is_text_tree(self):
        sql, is_json = compose_explain_sql(SERVER_FLAVOR_MYSQL, True, "SELECT 1")
        assert sql == "EXPLAIN ANALYZE SELECT 1"
        assert is_json is False

    def test_mysql_plain_is_json(self):
        sql, is_json = compose_explain_sql(SERVER_FLAVOR_MYSQL, False, "SELECT 1")
        assert sql == "EXPLAIN FORMAT=JSON SELECT 1"
        assert is_json is True

    def test_mariadb_analyze_uses_analyze_format_json(self):
        """MariaDB has no EXPLAIN ANALYZE; its runtime-stats statement is
        ANALYZE FORMAT=JSON. Composing MySQL's spelling would be a
        server-side syntax error on every MariaDB explain-analyze."""
        sql, is_json = compose_explain_sql(SERVER_FLAVOR_MARIADB, True, "SELECT 1")
        assert sql == "ANALYZE FORMAT=JSON SELECT 1"
        assert is_json is True

    def test_mariadb_plain_is_same_spelling_as_mysql(self):
        sql, is_json = compose_explain_sql(SERVER_FLAVOR_MARIADB, False, "SELECT 1")
        assert sql == "EXPLAIN FORMAT=JSON SELECT 1"
        assert is_json is True

    def test_unknown_flavor_raises(self):
        with pytest.raises(ValueError, match="unknown server flavor"):
            compose_explain_sql("percona", True, "SELECT 1")

    def test_explain_sends_flavor_correct_sql(self):
        """End-to-end through explain(): a connector whose server is
        MariaDB must send ANALYZE FORMAT=JSON, and parse the JSON plan."""
        cur = _FakeCursor([('{"query_block": {}}',)])
        conn = MariaDBConnector({"database": "test"})
        conn._pool = _FakePool(cur)  # type: ignore[assignment]
        conn._server_flavor = SERVER_FLAVOR_MARIADB
        result = asyncio.run(conn.explain("SELECT 1", analyze=True))
        assert cur.executed == [("ANALYZE FORMAT=JSON SELECT 1", None)]
        # ANALYZE executes the statement, so it runs read-only at the server.
        assert cur.read_only_transactions == 1
        assert result.plan_json == {"query_block": {}}


# ---------------------------------------------------------------------------
# MariaDB get_version()
# ---------------------------------------------------------------------------


class TestMariaDBVersion:
    def _conn_with_version(self, raw):
        conn = MariaDBConnector({"database": "test"})
        conn._pool = _FakePool(_FakeCursor([(raw,)]))  # type: ignore[assignment]
        return conn

    def test_leads_with_flavor(self):
        conn = self._conn_with_version("11.4.2-MariaDB-ubu2404")
        assert asyncio.run(conn.get_version()) == "MariaDB 11.4.2"

    def test_compat_prefix_reports_real_version(self):
        """The replication-compat prefix ("5.5.5-...") must not be
        mistaken for the server version."""
        conn = self._conn_with_version("5.5.5-10.6.16-MariaDB-log")
        assert asyncio.run(conn.get_version()) == "MariaDB 10.6.16"

    def test_non_mariadb_server_passes_through_raw(self, caplog):
        """A mariadb-key connection pointed at genuine MySQL must not
        mislabel the server — raw string comes back, with a warning."""
        conn = self._conn_with_version("8.0.36")
        with caplog.at_level("WARNING"):
            assert asyncio.run(conn.get_version()) == "8.0.36"
        assert "did not identify as MariaDB" in caplog.text

    def test_mysql_key_version_is_untouched(self):
        conn = MySQLConnector({"database": "test"})
        conn._pool = _FakePool(_FakeCursor([("11.4.2-MariaDB-ubu2404",)]))  # type: ignore[assignment]
        assert asyncio.run(conn.get_version()) == "11.4.2-MariaDB-ubu2404"


# ---------------------------------------------------------------------------
# Packaging
# ---------------------------------------------------------------------------


class TestEntryPoint:
    def test_mariadb_key_moved_to_wrapper_package(self):
        """The mariadb connector key is owned by the datalic-mariadb
        wrapper package (per-provider library strategy); this repo keeps
        the implementation class but must NOT register the key itself,
        or installing both packages would double-register it."""
        from importlib.metadata import entry_points

        eps = {
            ep.name: ep.value
            for ep in entry_points(group="datalic.connectors")
            if ep.value.startswith("datalic_mysql")
        }
        assert eps.get("mysql") == "datalic_mysql:MySQLConnector"
        assert "mariadb" not in eps

    def test_mariadb_class_still_exported(self):
        from datalic_mysql import MariaDBConnector

        assert MariaDBConnector.database_type == "mariadb"
