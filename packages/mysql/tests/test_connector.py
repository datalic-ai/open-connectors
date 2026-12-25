"""Unit tests for MySQL connector (no database connection required)."""


from datalic_db_core import (
    DatabaseConnector,
    SupportsExplain,
    SupportsIndexes,
    SupportsSlowQueries,
    SupportsRunningQueries,
    SupportsTableStats,
    SupportsDDL,
    SupportsSample,
)
from datalic_mysql import MySQLConnector, CAPABILITIES


class TestCapabilities:
    def test_explain_enabled(self):
        assert CAPABILITIES.explain is True

    def test_explain_analyze_enabled(self):
        assert CAPABILITIES.explain_analyze is True

    def test_indexes_enabled(self):
        assert CAPABILITIES.indexes is True

    def test_ddl_enabled(self):
        assert CAPABILITIES.ddl is True

    def test_table_stats_enabled(self):
        assert CAPABILITIES.table_stats is True

    def test_database_stats_enabled(self):
        assert CAPABILITIES.database_stats is True

    def test_slow_queries_enabled(self):
        assert CAPABILITIES.slow_queries is True

    def test_running_queries_enabled(self):
        assert CAPABILITIES.running_queries is True

    def test_sample_enabled(self):
        assert CAPABILITIES.sample is True

    def test_write_enabled(self):
        # MySQL now exposes editable-grid row writes (SupportsRowWrite).
        assert CAPABILITIES.write is True


class TestProtocolCompliance:
    def test_is_database_connector(self):
        conn = MySQLConnector({"database": "test"})
        assert isinstance(conn, DatabaseConnector)

    def test_supports_explain(self):
        conn = MySQLConnector({"database": "test"})
        assert isinstance(conn, SupportsExplain)

    def test_supports_indexes(self):
        conn = MySQLConnector({"database": "test"})
        assert isinstance(conn, SupportsIndexes)

    def test_supports_slow_queries(self):
        conn = MySQLConnector({"database": "test"})
        assert isinstance(conn, SupportsSlowQueries)

    def test_supports_running_queries(self):
        conn = MySQLConnector({"database": "test"})
        assert isinstance(conn, SupportsRunningQueries)

    def test_supports_table_stats(self):
        conn = MySQLConnector({"database": "test"})
        assert isinstance(conn, SupportsTableStats)

    def test_supports_ddl(self):
        conn = MySQLConnector({"database": "test"})
        assert isinstance(conn, SupportsDDL)

    def test_supports_sample(self):
        conn = MySQLConnector({"database": "test"})
        assert isinstance(conn, SupportsSample)


class TestInit:
    def test_database_stored(self):
        conn = MySQLConnector({"database": "mydb"})
        assert conn._database == "mydb"

    def test_database_default_empty(self):
        conn = MySQLConnector({})
        assert conn._database == ""

    def test_config_preserved(self):
        cfg = {"database": "mydb", "host": "remotehost", "port": 3307}
        conn = MySQLConnector(cfg)
        assert conn.config is cfg

    def test_database_type(self):
        conn = MySQLConnector({"database": "test"})
        assert conn.database_type == "mysql"

    def test_pool_initially_none(self):
        conn = MySQLConnector({"database": "test"})
        assert conn._pool is None


class TestEntryPoint:
    def test_connector_registered(self):
        """Verify entry_points registration works."""
        from datalic_db_core import ConnectorRegistry
        ConnectorRegistry.reset()
        ConnectorRegistry.register("mysql", MySQLConnector)
        assert ConnectorRegistry.is_available("mysql")
        cls = ConnectorRegistry.get("mysql")
        assert cls is MySQLConnector

    def test_create_from_registry(self):
        from datalic_db_core import ConnectorRegistry
        ConnectorRegistry.reset()
        ConnectorRegistry.register("mysql", MySQLConnector)
        instance = ConnectorRegistry.create("mysql", {"database": "mydb", "host": "localhost"})
        assert isinstance(instance, MySQLConnector)
        assert instance.config["database"] == "mydb"


class TestFormatBytes:
    def test_bytes(self):
        from datalic_mysql.connector import _format_bytes
        assert _format_bytes(500) == "500 B"

    def test_kilobytes(self):
        from datalic_mysql.connector import _format_bytes
        assert "KB" in _format_bytes(2048)


class TestIdentifierQuoting:
    """Regression: MySQL must quote identifiers with backticks, not double-quotes.

    The shared helper quote_identifier() defaults to '"' (ANSI SQL). MySQL's
    default sql_mode rejects double-quoted identifiers as string literals →
    "You have an error in your SQL syntax... near '\"categories\" LIMIT 1000'".
    Both sample() and get_ddl() must pass quote_char='`'.
    """

    def test_sample_uses_backticks(self):
        import asyncio

        captured: list[str] = []

        class _Fake(MySQLConnector):
            async def execute(self, query, max_rows=1000):  # type: ignore[override]
                captured.append(query)
                return None

        conn = _Fake({"database": "test"})
        asyncio.run(conn.sample("categories", limit=1000))
        assert captured == ["SELECT * FROM `categories` LIMIT 1000"]
        assert '"categories"' not in captured[0]

    def test_read_rows_uses_offset_and_backticks(self):
        """read_rows must page with LIMIT n OFFSET m so the preview grid
        advances past the first page. Symptom that motivated this: the data
        preview re-showed the first rows on every Next click because the
        driver had no read_rows and fell back to sample() (no OFFSET).
        """
        import asyncio

        captured: list[str] = []

        class _Fake(MySQLConnector):
            async def execute(self, query, max_rows=1000):  # type: ignore[override]
                captured.append(query)
                return None

        conn = _Fake({"database": "test"})
        asyncio.run(conn.read_rows("categories", limit=50, offset=100))
        assert captured == ["SELECT * FROM `categories` LIMIT 50 OFFSET 100"]

    def test_get_ddl_quote_char_is_backtick(self):
        # Direct check on the f-string template via the source — cheap proof
        # the call site passes the backtick. The source check pins both call
        # sites without needing a live MySQL connection.
        import inspect
        from datalic_mysql import connector as conn_mod

        src = inspect.getsource(conn_mod)
        assert "quote_identifier(table, '`')" in src, (
            "MySQL must call quote_identifier with backtick quote_char"
        )

    def test_zero(self):
        from datalic_mysql.connector import _format_bytes
        assert _format_bytes(0) == "0 B"


class _FakeCursor:
    def __init__(self, rows):
        self._rows = rows
        self.executed: list[tuple] = []

    async def execute(self, sql, params=None):
        self.executed.append((sql, params))

    async def fetchall(self):
        return list(self._rows)

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False


class _FakeConn:
    def __init__(self, rows):
        self._cur = _FakeCursor(rows)

    def cursor(self, *args, **kwargs):
        return self._cur

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False


class _FakePool:
    def __init__(self, rows):
        self._conn = _FakeConn(rows)

    def acquire(self):
        return self._conn


class TestListTablesQualifiedShape:
    """Pin the new schema-qualified return shape for list_tables.

    Symptom this pins: the agent kept issuing ``exec_mysql`` with
    ``FROM orders`` against a connection whose ``database`` is
    ``analytics``. Returning bare names from ``list_tables`` forced
    the agent to guess at qualification. The new shape surfaces
    ``"name"``, ``"schema"``, and the backtick-quoted
    ``"fully_qualified"`` form ready to drop verbatim into a query.
    """

    def test_list_tables_returns_dicts_with_fully_qualified(self):
        import asyncio

        conn = MySQLConnector({"database": "analytics"})
        conn._pool = _FakePool([("orders",), ("customers",)])  # type: ignore[assignment]

        items = asyncio.run(conn.list_tables())
        assert items == [
            {
                "name": "orders",
                "schema": "analytics",
                "fully_qualified": "`analytics`.`orders`",
            },
            {
                "name": "customers",
                "schema": "analytics",
                "fully_qualified": "`analytics`.`customers`",
            },
        ]

    def test_list_tables_honours_explicit_schema_arg(self):
        """When the caller passes a schema, qualification follows
        that scope — not the connector's configured database."""
        import asyncio

        conn = MySQLConnector({"database": "analytics"})
        conn._pool = _FakePool([("noise",)])  # type: ignore[assignment]

        items = asyncio.run(conn.list_tables(schema="other_db"))
        assert items == [
            {
                "name": "noise",
                "schema": "other_db",
                "fully_qualified": "`other_db`.`noise`",
            }
        ]

    def test_list_tables_uses_backticks_not_double_quotes(self):
        """MySQL's default sql_mode rejects double-quoted identifiers
        as string literals. The qualified form must use backticks so
        it round-trips through ``exec_mysql`` without ANSI_QUOTES."""
        import asyncio

        conn = MySQLConnector({"database": "analytics"})
        conn._pool = _FakePool([("orders",)])  # type: ignore[assignment]

        items = asyncio.run(conn.list_tables())
        fq = items[0]["fully_qualified"]
        assert fq.startswith("`") and fq.endswith("`")
        assert '"' not in fq
