"""Unit tests for ClickHouse connector."""

import asyncio

from datalic_db_core import (
    DatabaseConnector, SupportsExplain, SupportsIndexes,
    SupportsSlowQueries, SupportsRunningQueries, SupportsTableStats,
    SupportsDDL, SupportsSample, ConnectorRegistry,
)
from datalic_clickhouse import ClickHouseConnector, CAPABILITIES


def _run(coro):
    return asyncio.run(coro)


class _FakeClient:
    """Minimal stand-in for clickhouse-driver Client.

    Records ``execute`` calls and returns the queued response. Avoids
    a live ClickHouse server so the list_tables shape contract can be
    tested in pure unit style.
    """

    def __init__(self, response):
        self._response = response
        self.calls: list[tuple] = []

    def execute(self, query, *args, **kwargs):
        self.calls.append((query, args, kwargs))
        return self._response


class TestCapabilities:
    def test_features(self):
        assert CAPABILITIES.explain is True
        assert CAPABILITIES.indexes is True
        assert CAPABILITIES.table_stats is True
        assert CAPABILITIES.ddl is True
        assert CAPABILITIES.slow_queries is True
        assert CAPABILITIES.running_queries is True
        assert CAPABILITIES.sample is True
        assert CAPABILITIES.write is False


class TestProtocolCompliance:
    def test_is_database_connector(self):
        c = ClickHouseConnector({"database": "test"})
        assert isinstance(c, DatabaseConnector)

    def test_supports_explain(self):
        assert isinstance(ClickHouseConnector({"database": "t"}), SupportsExplain)

    def test_supports_indexes(self):
        assert isinstance(ClickHouseConnector({"database": "t"}), SupportsIndexes)

    def test_supports_table_stats(self):
        assert isinstance(ClickHouseConnector({"database": "t"}), SupportsTableStats)

    def test_supports_ddl(self):
        assert isinstance(ClickHouseConnector({"database": "t"}), SupportsDDL)

    def test_supports_slow_queries(self):
        assert isinstance(ClickHouseConnector({"database": "t"}), SupportsSlowQueries)

    def test_supports_running_queries(self):
        assert isinstance(ClickHouseConnector({"database": "t"}), SupportsRunningQueries)

    def test_supports_sample(self):
        assert isinstance(ClickHouseConnector({"database": "t"}), SupportsSample)


class TestInit:
    def test_database_default(self):
        c = ClickHouseConnector({})
        assert c._database == "default"

    def test_database_custom(self):
        c = ClickHouseConnector({"database": "analytics"})
        assert c._database == "analytics"

    def test_database_type(self):
        assert ClickHouseConnector({}).database_type == "clickhouse"

    def test_client_none(self):
        assert ClickHouseConnector({})._client is None


class TestEntryPoint:
    def test_register(self):
        ConnectorRegistry.reset()
        ConnectorRegistry.register("clickhouse", ClickHouseConnector)
        assert ConnectorRegistry.is_available("clickhouse")

    def test_create(self):
        ConnectorRegistry.reset()
        ConnectorRegistry.register("clickhouse", ClickHouseConnector)
        c = ConnectorRegistry.create("clickhouse", {"database": "test"})
        assert isinstance(c, ClickHouseConnector)


class TestListTables:
    """Pin the database-qualified canonical shape returned by
    ``list_tables``. ClickHouse's "schema" concept is "database" —
    backticked ```database`.`table``` is the form
    that drops verbatim into ``exec_clickhouse``."""

    def test_list_tables_returns_database_qualified_dict_shape(self):
        c = ClickHouseConnector({"database": "analytics"})
        # SHOW TABLES returns a list of (name,) tuples.
        c._client = _FakeClient([("events",), ("sales",)])

        items = _run(c.list_tables())

        assert items == [
            {
                "name": "events",
                "schema": "analytics",
                "fully_qualified": "`analytics`.`events`",
            },
            {
                "name": "sales",
                "schema": "analytics",
                "fully_qualified": "`analytics`.`sales`",
            },
        ]

    def test_list_tables_honours_explicit_schema_arg(self):
        """When the caller asks for a specific database, qualification
        follows that scope — not the connector's default database."""
        c = ClickHouseConnector({"database": "analytics"})
        c._client = _FakeClient([("noise",)])

        items = _run(c.list_tables(schema="other_db"))

        assert items == [
            {
                "name": "noise",
                "schema": "other_db",
                "fully_qualified": "`other_db`.`noise`",
            }
        ]
        # Connector default ("analytics") must not leak into the result.
        assert all(it["schema"] == "other_db" for it in items)

    def test_list_tables_fully_qualified_round_trips_through_exec(self):
        """The ``fully_qualified`` string is meant to be pasted
        straight into ``exec_clickhouse``. Round-trip through
        ``execute`` to prove no further quoting work is needed."""
        c = ClickHouseConnector({"database": "analytics"})
        c._client = _FakeClient([("events",)])

        items = _run(c.list_tables())
        fq = items[0]["fully_qualified"]
        assert fq == "`analytics`.`events`"

        # Swap the fake response for a tabular execute() result and
        # paste the qualified form into a downstream query.
        c._client = _FakeClient((
            [(42,)],  # rows
            [("n", "UInt64")],  # col types
        ))
        resp = _run(c.execute(f"SELECT count() AS n FROM {fq}"))
        assert resp.row_count == 1
        # The qualified form was forwarded verbatim to the driver.
        assert fq in c._client.calls[0][0]
