"""Unit tests for Snowflake connector (no database connection required)."""

import asyncio


from datalic_db_core import (
    DatabaseConnector,
    SupportsExplain,
    SupportsIndexes,
    SupportsTableStats,
    SupportsDDL,
    SupportsSample,
)
from datalic_snowflake import SnowflakeConnector, CAPABILITIES


def _run(coro):
    return asyncio.new_event_loop().run_until_complete(coro)


class _FakeCursor:
    """Minimal cursor stub: records executed SQL and returns canned rows."""

    def __init__(self, rows):
        self._rows = rows
        self.last_sql: str | None = None
        self.last_params: tuple | None = None

    def execute(self, sql, params=None):
        self.last_sql = sql
        self.last_params = params

    def fetchall(self):
        return list(self._rows)

    def close(self):
        pass


class _FakeConn:
    def __init__(self, rows):
        self._cur = _FakeCursor(rows)

    def cursor(self):
        return self._cur


class TestCapabilities:
    def test_explain_enabled(self):
        assert CAPABILITIES.explain is True

    def test_indexes_enabled(self):
        assert CAPABILITIES.indexes is True

    def test_table_stats_enabled(self):
        assert CAPABILITIES.table_stats is True

    def test_database_stats_enabled(self):
        assert CAPABILITIES.database_stats is True

    def test_ddl_enabled(self):
        assert CAPABILITIES.ddl is True

    def test_sample_enabled(self):
        assert CAPABILITIES.sample is True

    def test_write_enabled(self):
        # Snowflake now exposes editable-grid row writes (SupportsRowWrite).
        assert CAPABILITIES.write is True

    def test_slow_queries_disabled(self):
        assert CAPABILITIES.slow_queries is False

    def test_running_queries_disabled(self):
        assert CAPABILITIES.running_queries is False


class TestProtocolCompliance:
    def test_is_database_connector(self):
        conn = SnowflakeConnector({"account": "test", "database": "test"})
        assert isinstance(conn, DatabaseConnector)

    def test_supports_explain(self):
        conn = SnowflakeConnector({"account": "test", "database": "test"})
        assert isinstance(conn, SupportsExplain)

    def test_supports_indexes(self):
        conn = SnowflakeConnector({"account": "test", "database": "test"})
        assert isinstance(conn, SupportsIndexes)

    def test_supports_table_stats(self):
        conn = SnowflakeConnector({"account": "test", "database": "test"})
        assert isinstance(conn, SupportsTableStats)

    def test_supports_ddl(self):
        conn = SnowflakeConnector({"account": "test", "database": "test"})
        assert isinstance(conn, SupportsDDL)

    def test_supports_sample(self):
        conn = SnowflakeConnector({"account": "test", "database": "test"})
        assert isinstance(conn, SupportsSample)


class TestInit:
    def test_default_schema(self):
        conn = SnowflakeConnector({"account": "test", "database": "test"})
        assert conn._schema == "PUBLIC"

    def test_custom_schema(self):
        conn = SnowflakeConnector({"account": "test", "database": "test", "schema": "MY_SCHEMA"})
        assert conn._schema == "MY_SCHEMA"

    def test_database_type(self):
        conn = SnowflakeConnector({"account": "test", "database": "test"})
        assert conn.database_type == "snowflake"

    def test_config_preserved(self):
        cfg = {"account": "acct", "database": "db", "warehouse": "wh"}
        conn = SnowflakeConnector(cfg)
        assert conn.config is cfg

    def test_conn_initially_none(self):
        conn = SnowflakeConnector({"account": "test", "database": "test"})
        assert conn._conn is None


class TestEntryPoint:
    def test_connector_registered(self):
        from datalic_db_core import ConnectorRegistry
        ConnectorRegistry.reset()
        ConnectorRegistry.register("snowflake", SnowflakeConnector)
        assert ConnectorRegistry.is_available("snowflake")
        cls = ConnectorRegistry.get("snowflake")
        assert cls is SnowflakeConnector

    def test_create_from_registry(self):
        from datalic_db_core import ConnectorRegistry
        ConnectorRegistry.reset()
        ConnectorRegistry.register("snowflake", SnowflakeConnector)
        instance = ConnectorRegistry.create(
            "snowflake", {"account": "acct", "database": "mydb"}
        )
        assert isinstance(instance, SnowflakeConnector)
        assert instance.config["database"] == "mydb"


class TestFormatBytes:
    def test_bytes(self):
        from datalic_snowflake.connector import _format_bytes
        assert _format_bytes(500) == "500 B"

    def test_kilobytes(self):
        from datalic_snowflake.connector import _format_bytes
        assert "KB" in _format_bytes(2048)

    def test_zero(self):
        from datalic_snowflake.connector import _format_bytes
        assert _format_bytes(0) == "0 B"


class TestListTables:
    """``list_tables`` returns dialect-quoted, schema-qualified names so
    callers can drop ``item["fully_qualified"]`` straight into an
    ``exec_snowflake`` call without reasoning about quoting or the
    Snowflake unquoted-identifier uppercasing rule."""

    def test_three_part_form_when_database_tracked(self):
        conn = SnowflakeConnector({
            "account": "test", "database": "ANALYTICS", "schema": "SALES",
        })
        conn._conn = _FakeConn([("ORDERS",), ("CUSTOMERS",)])

        items = _run(conn.list_tables())

        assert items == [
            {
                "name": "ORDERS",
                "schema": "SALES",
                "fully_qualified": '"ANALYTICS"."SALES"."ORDERS"',
            },
            {
                "name": "CUSTOMERS",
                "schema": "SALES",
                "fully_qualified": '"ANALYTICS"."SALES"."CUSTOMERS"',
            },
        ]

    def test_two_part_form_when_database_absent(self):
        conn = SnowflakeConnector({"account": "test", "schema": "SALES"})
        # Override the empty-string default the connector stashes when
        # the caller omits a database.
        conn.config["database"] = ""
        conn._conn = _FakeConn([("ORDERS",)])

        items = _run(conn.list_tables())

        assert items == [
            {
                "name": "ORDERS",
                "schema": "SALES",
                "fully_qualified": '"SALES"."ORDERS"',
            },
        ]

    def test_honours_explicit_schema_arg(self):
        conn = SnowflakeConnector({
            "account": "test", "database": "ANALYTICS", "schema": "PUBLIC",
        })
        conn._conn = _FakeConn([("WIDGETS",)])

        items = _run(conn.list_tables(schema="REPORTING"))

        # The qualification follows the caller's scope, not the default.
        assert items[0]["schema"] == "REPORTING"
        assert items[0]["fully_qualified"] == '"ANALYTICS"."REPORTING"."WIDGETS"'

    def test_preserves_case_sensitive_identifiers(self):
        """Snowflake uppercases unquoted identifiers. The qualified
        form wraps each part in ANSI double-quotes so a table stored
        as ``"MixedCase"`` round-trips correctly when pasted into a
        follow-up query."""
        conn = SnowflakeConnector({
            "account": "test", "database": "Mix", "schema": "Sch",
        })
        conn._conn = _FakeConn([("MixedCase",)])

        items = _run(conn.list_tables())

        assert items[0]["fully_qualified"] == '"Mix"."Sch"."MixedCase"'
