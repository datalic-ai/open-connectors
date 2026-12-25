"""Capabilities, protocol compliance, and init (no network)."""

import asyncio

from datalic_db_core import (
    DatabaseConnector,
    SupportsDDL,
    SupportsExplain,
    SupportsIndexes,
    SupportsSample,
    SupportsTableStats,
    SupportsVectorSearch,
)
from datalic_pinecone import CAPABILITIES, PineconeConnector


def _run(coro):
    return asyncio.new_event_loop().run_until_complete(coro)


class TestCapabilities:
    def test_vector_search_enabled(self):
        assert CAPABILITIES.vector_search is True

    def test_database_stats_enabled(self):
        assert CAPABILITIES.database_stats is True

    def test_aggregation_disabled(self):
        assert CAPABILITIES.aggregation is False

    def test_write_disabled(self):
        assert CAPABILITIES.write is False

    def test_sample_disabled(self):
        # 'list' (the only vector-free enumeration) is serverless-only, so a
        # uniform sample cannot be promised — the flag stays off.
        assert CAPABILITIES.sample is False

    def test_paging_disabled(self):
        assert CAPABILITIES.paging is False

    def test_full_text_search_disabled(self):
        assert CAPABILITIES.full_text_search is False


class TestProtocolCompliance:
    def test_is_database_connector(self):
        conn = PineconeConnector({"api_key": "k"})
        assert isinstance(conn, DatabaseConnector)

    def test_supports_vector_search(self):
        conn = PineconeConnector({"api_key": "k"})
        assert isinstance(conn, SupportsVectorSearch)

    def test_does_not_support_explain(self):
        conn = PineconeConnector({"api_key": "k"})
        assert not isinstance(conn, SupportsExplain)

    def test_does_not_support_indexes(self):
        conn = PineconeConnector({"api_key": "k"})
        assert not isinstance(conn, SupportsIndexes)

    def test_does_not_support_ddl(self):
        conn = PineconeConnector({"api_key": "k"})
        assert not isinstance(conn, SupportsDDL)

    def test_does_not_support_table_stats(self):
        conn = PineconeConnector({"api_key": "k"})
        assert not isinstance(conn, SupportsTableStats)

    def test_does_not_support_sample(self):
        conn = PineconeConnector({"api_key": "k"})
        assert not isinstance(conn, SupportsSample)


class TestInit:
    def test_database_type(self):
        assert PineconeConnector({}).database_type == "pinecone"

    def test_connect_without_api_key_raises(self):
        conn = PineconeConnector({})
        try:
            _run(conn.connect())
        except ValueError as e:
            assert "api_key" in str(e)
        else:
            raise AssertionError("connect without api_key must raise")

    def test_get_version_reports_sdk(self):
        conn = PineconeConnector({"api_key": "k"})
        version = _run(conn.get_version())
        assert version.startswith("Pinecone SDK ")
