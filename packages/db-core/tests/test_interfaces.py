"""Tests for protocol interfaces and capability checking."""

from datalic_db_core.interfaces import (
    DatabaseConnector,
    SupportsExplain,
    SupportsIndexes,
    SupportsSlowQueries,
    SupportsTableStats,
    table_ref_name,
)
from datalic_db_core.models import (
    DatabaseStats,
    ExplainResult,
    QueryResponse,
    SchemaResponse,
    TableStats,
)


class MockFullConnector:
    """A connector that implements all interfaces."""

    database_type = "mock"

    async def connect(self): pass
    async def disconnect(self): pass
    async def test_connection(self): return True
    async def list_tables(self, schema=None): return ["users"]
    async def describe_table(self, table, schema=None): return SchemaResponse(name=table)
    async def execute(self, query, max_rows=1000, timeout_seconds=None): return QueryResponse()
    async def get_version(self): return "1.0"
    async def get_database_stats(self): return DatabaseStats()
    async def explain(self, query, analyze=False): return ExplainResult()
    async def get_indexes(self, table, schema=None): return []
    async def get_table_stats(self, table, schema=None): return TableStats()
    async def get_slow_queries(self, limit=10): return []


class MockMinimalConnector:
    """A connector that only implements required interface."""

    database_type = "minimal"

    async def connect(self): pass
    async def disconnect(self): pass
    async def test_connection(self): return True
    async def list_tables(self, schema=None): return []
    async def describe_table(self, table, schema=None): return SchemaResponse()
    async def execute(self, query, max_rows=1000, timeout_seconds=None): return QueryResponse()
    async def get_version(self): return "1.0"
    async def get_database_stats(self): return DatabaseStats()


class TestDatabaseConnectorProtocol:
    def test_full_connector_is_database_connector(self):
        assert isinstance(MockFullConnector(), DatabaseConnector)

    def test_minimal_connector_is_database_connector(self):
        assert isinstance(MockMinimalConnector(), DatabaseConnector)


class TestOptionalProtocols:
    def test_full_supports_explain(self):
        assert isinstance(MockFullConnector(), SupportsExplain)

    def test_full_supports_indexes(self):
        assert isinstance(MockFullConnector(), SupportsIndexes)

    def test_full_supports_table_stats(self):
        assert isinstance(MockFullConnector(), SupportsTableStats)

    def test_full_supports_slow_queries(self):
        assert isinstance(MockFullConnector(), SupportsSlowQueries)

    def test_minimal_does_not_support_explain(self):
        assert not isinstance(MockMinimalConnector(), SupportsExplain)

    def test_minimal_does_not_support_indexes(self):
        assert not isinstance(MockMinimalConnector(), SupportsIndexes)

    def test_minimal_does_not_support_slow_queries(self):
        assert not isinstance(MockMinimalConnector(), SupportsSlowQueries)


class TestTableRefName:
    """``table_ref_name`` is the one place the list_tables item shape is read.

    The SQL drivers (Postgres, MySQL, SQLite, DuckDB) return list_tables items
    as ``{"name", "schema", "fully_qualified"}`` mappings, not bare strings.
    A consumer that stringified the whole mapping shipped a table object into a
    React render path and white-screened the Data Explorer.
    """

    def test_bare_string_passthrough(self):
        assert table_ref_name("orders") == "orders"

    def test_mapping_extracts_name(self):
        item = {"name": "orders", "schema": "public", "fully_qualified": '"public"."orders"'}
        assert table_ref_name(item) == "orders"

    def test_mapping_without_name_does_not_raise(self):
        # Defensive: never let a missing name blow up a caller mid-iteration.
        assert isinstance(table_ref_name({"schema": "public"}), str)

    def test_non_string_name_is_coerced(self):
        # A driver bug that nests an object under "name" must not reach a UI
        # render path as a raw object — coerce to str at the seam.
        assert isinstance(table_ref_name({"name": {"oops": 1}}), str)


class TestExecuteCursorParam:
    """The cursor-paging contract on ``DatabaseConnector.execute``.

    A store that isn't offset-addressable (Redis SCAN, DynamoDB
    LastEvaluatedKey) resumes from an opaque ``cursor`` token instead of an
    ``offset``. The token is surfaced as :attr:`QueryResponse.next_cursor`. The
    engine signature-inspects ``execute`` for this param (mirroring how it
    detects ``order_by``), so the parameter name is a load-bearing seam.
    """

    def test_execute_signature_declares_cursor(self):
        import inspect

        params = inspect.signature(DatabaseConnector.execute).parameters
        assert "cursor" in params
        assert params["cursor"].default is None

    def test_query_response_carries_next_cursor(self):
        assert QueryResponse().next_cursor is None
        assert QueryResponse(next_cursor="abc").next_cursor == "abc"
