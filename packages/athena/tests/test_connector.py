"""Unit tests for the Athena connector's shape: capabilities, protocols, config."""

from datetime import date, datetime
from decimal import Decimal

from datalic_db_core import (
    ConnectorRegistry,
    DatabaseConnector,
    SupportsExplain,
    SupportsKillQuery,
    SupportsLocks,
    SupportsObjectDDL,
    SupportsObjectList,
    SupportsObjectSearch,
    SupportsRunningQueries,
    SupportsSample,
    SupportsSlowQueries,
)
from datalic_athena import AthenaConnector, CAPABILITIES
from datalic_athena.connector import _convert_value


class TestCapabilities:
    def test_features(self):
        assert CAPABILITIES.explain is True
        assert CAPABILITIES.slow_queries is False
        assert CAPABILITIES.running_queries is True
        assert CAPABILITIES.kill_query is True
        assert CAPABILITIES.locks is False
        assert CAPABILITIES.write is False
        assert CAPABILITIES.sample is True
        assert CAPABILITIES.table_stats is False
        assert CAPABILITIES.database_stats is True


class TestProtocolCompliance:
    def test_is_database_connector(self):
        c = AthenaConnector({"region": "eu-west-1"})
        assert isinstance(c, DatabaseConnector)

    def test_supports_explain(self):
        assert isinstance(AthenaConnector({}), SupportsExplain)

    def test_supports_running_queries(self):
        assert isinstance(AthenaConnector({}), SupportsRunningQueries)

    def test_supports_kill_query(self):
        assert isinstance(AthenaConnector({}), SupportsKillQuery)

    def test_supports_sample(self):
        assert isinstance(AthenaConnector({}), SupportsSample)

    def test_supports_object_catalog(self):
        c = AthenaConnector({})
        assert isinstance(c, SupportsObjectList)
        assert isinstance(c, SupportsObjectDDL)
        assert isinstance(c, SupportsObjectSearch)

    def test_no_slow_queries(self):
        assert not isinstance(AthenaConnector({}), SupportsSlowQueries)

    def test_no_locks(self):
        assert not isinstance(AthenaConnector({}), SupportsLocks)


class TestInit:
    def test_database_type(self):
        assert AthenaConnector({}).database_type == "athena"

    def test_defaults(self):
        c = AthenaConnector({})
        assert c._region == "us-east-1"
        assert c._workgroup == "primary"
        assert c._catalog == "AwsDataCatalog"
        assert c._database == "default"
        assert c._output_location is None

    def test_custom_config(self):
        c = AthenaConnector({
            "region": "eu-west-1",
            "workgroup": "analytics",
            "database": "sales",
            "catalog": "my_catalog",
            "output_location": "s3://bucket/results/",
        })
        assert c._region == "eu-west-1"
        assert c._workgroup == "analytics"
        assert c._database == "sales"
        assert c._catalog == "my_catalog"
        assert c._output_location == "s3://bucket/results/"

    def test_clients_start_none(self):
        c = AthenaConnector({})
        assert c._athena is None
        assert c._glue is None


class TestConvertValue:
    """GetQueryResults serializes every cell as a string; the declared
    column type from ResultSetMetadata drives the conversion back."""

    def test_none_stays_none(self):
        assert _convert_value(None, "bigint") is None

    def test_integers(self):
        assert _convert_value("42", "bigint") == 42
        assert _convert_value("7", "integer") == 7
        assert _convert_value("-3", "smallint") == -3

    def test_floats(self):
        assert _convert_value("1.5", "double") == 1.5
        assert _convert_value("2.25", "real") == 2.25

    def test_decimal(self):
        v = _convert_value("19.99", "decimal(10,2)")
        assert isinstance(v, Decimal)
        assert v == Decimal("19.99")

    def test_boolean(self):
        assert _convert_value("true", "boolean") is True
        assert _convert_value("false", "boolean") is False

    def test_date_and_timestamp(self):
        assert _convert_value("2026-01-15", "date") == date(2026, 1, 15)
        assert _convert_value(
            "2026-01-15 12:30:45.123", "timestamp"
        ) == datetime(2026, 1, 15, 12, 30, 45, 123000)

    def test_varchar_passthrough(self):
        assert _convert_value("hello", "varchar") == "hello"

    def test_unparseable_value_returns_raw_string(self):
        assert _convert_value("not-a-number", "bigint") == "not-a-number"

    def test_complex_types_stay_strings(self):
        # Athena's array/map text rendering is not JSON — no guessing.
        assert _convert_value("[1, 2]", "array(integer)") == "[1, 2]"


class TestEntryPoint:
    def test_register(self):
        ConnectorRegistry.reset()
        ConnectorRegistry.register("athena", AthenaConnector)
        assert ConnectorRegistry.is_available("athena")

    def test_create(self):
        ConnectorRegistry.reset()
        ConnectorRegistry.register("athena", AthenaConnector)
        c = ConnectorRegistry.create("athena", {"region": "eu-west-1"})
        assert isinstance(c, AthenaConnector)
