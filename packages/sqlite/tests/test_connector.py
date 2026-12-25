"""Unit tests for SQLite connector (no database connection required)."""

import asyncio


from datalic_db_core import (
    DatabaseConnector,
    SupportsExplain,
    SupportsIndexes,
    SupportsTableStats,
    SupportsDDL,
    SupportsSample,
    SupportsSlowQueries,
    SupportsRunningQueries,
)
from datalic_sqlite import SQLiteConnector, CAPABILITIES


def _run(coro):
    return asyncio.new_event_loop().run_until_complete(coro)


class TestCapabilities:
    def test_explain_enabled(self):
        assert CAPABILITIES.explain is True

    def test_indexes_enabled(self):
        assert CAPABILITIES.indexes is True

    def test_ddl_enabled(self):
        assert CAPABILITIES.ddl is True

    def test_table_stats_enabled(self):
        assert CAPABILITIES.table_stats is True

    def test_database_stats_enabled(self):
        assert CAPABILITIES.database_stats is True

    def test_sample_enabled(self):
        assert CAPABILITIES.sample is True

    def test_slow_queries_not_declared(self):
        # SQLite has no slow query log
        assert not getattr(CAPABILITIES, "slow_queries", False)

    def test_running_queries_not_declared(self):
        assert not getattr(CAPABILITIES, "running_queries", False)


class TestProtocolCompliance:
    def test_is_database_connector(self):
        conn = SQLiteConnector({"path": ":memory:"})
        assert isinstance(conn, DatabaseConnector)

    def test_supports_explain(self):
        conn = SQLiteConnector({"path": ":memory:"})
        assert isinstance(conn, SupportsExplain)

    def test_supports_indexes(self):
        conn = SQLiteConnector({"path": ":memory:"})
        assert isinstance(conn, SupportsIndexes)

    def test_supports_table_stats(self):
        conn = SQLiteConnector({"path": ":memory:"})
        assert isinstance(conn, SupportsTableStats)

    def test_supports_ddl(self):
        conn = SQLiteConnector({"path": ":memory:"})
        assert isinstance(conn, SupportsDDL)

    def test_supports_sample(self):
        conn = SQLiteConnector({"path": ":memory:"})
        assert isinstance(conn, SupportsSample)

    def test_does_not_support_slow_queries(self):
        conn = SQLiteConnector({"path": ":memory:"})
        assert not isinstance(conn, SupportsSlowQueries)

    def test_does_not_support_running_queries(self):
        conn = SQLiteConnector({"path": ":memory:"})
        assert not isinstance(conn, SupportsRunningQueries)


class TestInit:
    def test_path_from_config(self):
        conn = SQLiteConnector({"path": "/tmp/test.db"})
        assert conn._path == "/tmp/test.db"

    def test_database_key_also_works(self):
        conn = SQLiteConnector({"database": "/tmp/other.db"})
        assert conn._path == "/tmp/other.db"

    def test_default_path_is_memory(self):
        conn = SQLiteConnector({})
        assert conn._path == ":memory:"

    def test_database_type(self):
        conn = SQLiteConnector({})
        assert conn.database_type == "sqlite"

    def test_config_preserved(self):
        cfg = {"path": "/data/app.db"}
        conn = SQLiteConnector(cfg)
        assert conn.config is cfg

    def test_conn_initially_none(self):
        conn = SQLiteConnector({})
        assert conn._conn is None


class TestEntryPoint:
    def test_connector_registered(self):
        """Verify entry_points registration works."""
        from datalic_db_core import ConnectorRegistry
        ConnectorRegistry.reset()
        ConnectorRegistry.register("sqlite", SQLiteConnector)
        assert ConnectorRegistry.is_available("sqlite")
        cls = ConnectorRegistry.get("sqlite")
        assert cls is SQLiteConnector

    def test_create_from_registry(self):
        from datalic_db_core import ConnectorRegistry
        ConnectorRegistry.reset()
        ConnectorRegistry.register("sqlite", SQLiteConnector)
        instance = ConnectorRegistry.create("sqlite", {"path": "/tmp/test.db"})
        assert isinstance(instance, SQLiteConnector)
        assert instance.config["path"] == "/tmp/test.db"


class TestListTables:
    """Schema-qualified return shape from list_tables.

    Symptom this pins: cross-dialect callers (the agent tool body and
    MCP server boundary) need a canonical, schema-qualified name they
    can drop into the next ``exec_sqlite`` call without having to know
    the dialect's quoting rules. Returning bare names forced the agent
    to re-derive the qualified form per turn; surfacing the qualified
    form directly stops that loop at the source.
    """

    def test_returns_dict_with_name_schema_and_fully_qualified(self):
        c = SQLiteConnector({"path": ":memory:", "read_only": False})
        _run(c.connect())
        _run(c.execute("CREATE TABLE sales (qty INTEGER)"))
        items = _run(c.list_tables())
        assert items == [
            {
                "name": "sales",
                "schema": "main",
                "fully_qualified": '"main"."sales"',
            }
        ]
        _run(c.disconnect())

    def test_fully_qualified_is_executable_round_trip(self):
        """The qualified string round-trips through ``execute`` without
        further quoting work — that is the whole point of returning it.
        """
        c = SQLiteConnector({"path": ":memory:", "read_only": False})
        _run(c.connect())
        _run(c.execute("CREATE TABLE sales (qty INTEGER)"))
        _run(c.execute("INSERT INTO sales VALUES (1), (2), (3)"))
        items = _run(c.list_tables())
        fq = items[0]["fully_qualified"]
        resp = _run(c.execute(f"SELECT COUNT(*) AS n FROM {fq}"))
        assert resp.row_count == 1
        assert resp.rows[0]["n"] == 3
        _run(c.disconnect())

    def test_filters_sqlite_internal_tables(self):
        c = SQLiteConnector({"path": ":memory:", "read_only": False})
        _run(c.connect())
        # An AUTOINCREMENT column triggers SQLite to create the
        # internal ``sqlite_sequence`` table — verify it is filtered.
        _run(c.execute(
            "CREATE TABLE items (id INTEGER PRIMARY KEY AUTOINCREMENT, v TEXT)"
        ))
        _run(c.execute("INSERT INTO items (v) VALUES ('a')"))
        names = {it["name"] for it in _run(c.list_tables())}
        assert names == {"items"}
        _run(c.disconnect())

    def test_explicit_schema_arg_overrides_default(self):
        """When the caller passes a ``schema`` (e.g., an ATTACH'd DB),
        qualification follows that scope instead of ``main``."""
        c = SQLiteConnector({"path": ":memory:", "read_only": False})
        _run(c.connect())
        _run(c.execute("CREATE TABLE sales (qty INTEGER)"))
        items = _run(c.list_tables(schema="aux"))
        assert items[0]["schema"] == "aux"
        assert items[0]["fully_qualified"] == '"aux"."sales"'
        _run(c.disconnect())


class TestFormatBytes:
    def test_bytes(self):
        from datalic_sqlite.connector import _format_bytes
        assert _format_bytes(500) == "500 B"

    def test_kilobytes(self):
        from datalic_sqlite.connector import _format_bytes
        assert "KB" in _format_bytes(2048)

    def test_zero(self):
        from datalic_sqlite.connector import _format_bytes
        assert _format_bytes(0) == "0 B"
