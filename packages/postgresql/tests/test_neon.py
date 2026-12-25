"""Unit tests for the Neon flavor (mocked asyncpg).

Neon presets are connection-string behavior: a longer default connect
timeout (compute cold start after autosuspend) and an optional
``options=endpoint%3D<id>`` DSN parameter for clients that cannot route
by SNI.
"""

import pytest

from datalic_postgresql import (
    CAPABILITIES,
    NEON_CAPABILITIES,
    NeonConnector,
    PostgreSQLConnector,
)


class TestFlavor:
    def test_database_type(self):
        conn = NeonConnector({"database": "test"})
        assert conn.database_type == "neon"

    def test_is_postgres_subclass(self):
        assert issubclass(NeonConnector, PostgreSQLConnector)

    def test_capabilities_match_plain_postgres(self):
        assert NEON_CAPABILITIES is CAPABILITIES


class TestConnectTimeout:
    def test_longer_default_connect_timeout(self):
        kwargs = NeonConnector({"host": "ep-x.us-east-2.aws.neon.tech"})._pool_kwargs()
        assert kwargs["timeout"] == 120.0

    def test_config_overrides_connect_timeout(self):
        kwargs = NeonConnector({"connect_timeout": 30})._pool_kwargs()
        assert kwargs["timeout"] == 30

    def test_plain_postgres_has_no_timeout_kwarg(self):
        # asyncpg's own default applies for plain Postgres — unchanged.
        assert "timeout" not in PostgreSQLConnector({"database": "t"})._pool_kwargs()


class TestEndpointOption:
    def test_endpoint_id_appended_as_dsn_option(self):
        kwargs = NeonConnector(
            {"host": "unrelated-proxy.example.com", "database": "neondb",
             "user": "u", "password": "p", "endpoint": "ep-cool-name-123456"}
        )._pool_kwargs()
        assert kwargs["dsn"].endswith("?options=endpoint%3Dep-cool-name-123456")

    def test_no_endpoint_config_means_no_option(self):
        kwargs = NeonConnector(
            {"host": "ep-cool-name-123456.us-east-2.aws.neon.tech"}
        )._pool_kwargs()
        assert "options=" not in kwargs["dsn"]

    def test_malformed_endpoint_id_refused(self):
        connector = NeonConnector({"endpoint": "ep-x&sslmode=disable"})
        with pytest.raises(ValueError, match="endpoint id"):
            connector._pool_kwargs()
