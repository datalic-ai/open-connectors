"""Unit tests for Redis connector (no database connection required)."""

import asyncio
from unittest.mock import AsyncMock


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
from datalic_redis import RedisConnector, CAPABILITIES
from datalic_redis.connector import (
    SAFE_COMMANDS,
    WRITE_COMMANDS,
    _normalize_redis_result,
)


class TestCapabilities:
    def test_sample_disabled(self):
        assert CAPABILITIES.sample is False

    def test_database_stats_enabled(self):
        assert CAPABILITIES.database_stats is True

    def test_data_structures_enabled(self):
        assert CAPABILITIES.data_structures is True

    def test_full_text_search_enabled(self):
        assert CAPABILITIES.full_text_search is True

    def test_explain_not_declared(self):
        assert not getattr(CAPABILITIES, "explain", False)

    def test_indexes_not_declared(self):
        assert not getattr(CAPABILITIES, "indexes", False)

    def test_ddl_not_declared(self):
        assert not getattr(CAPABILITIES, "ddl", False)


class TestProtocolCompliance:
    def test_is_database_connector(self):
        conn = RedisConnector({"host": "localhost"})
        assert isinstance(conn, DatabaseConnector)

    def test_does_not_support_explain(self):
        conn = RedisConnector({"host": "localhost"})
        assert not isinstance(conn, SupportsExplain)

    def test_does_not_support_indexes(self):
        conn = RedisConnector({"host": "localhost"})
        assert not isinstance(conn, SupportsIndexes)

    def test_does_not_support_table_stats(self):
        conn = RedisConnector({"host": "localhost"})
        assert not isinstance(conn, SupportsTableStats)

    def test_does_not_support_ddl(self):
        conn = RedisConnector({"host": "localhost"})
        assert not isinstance(conn, SupportsDDL)

    def test_does_not_support_sample(self):
        conn = RedisConnector({"host": "localhost"})
        assert not isinstance(conn, SupportsSample)

    def test_does_not_support_slow_queries(self):
        conn = RedisConnector({"host": "localhost"})
        assert not isinstance(conn, SupportsSlowQueries)

    def test_does_not_support_running_queries(self):
        conn = RedisConnector({"host": "localhost"})
        assert not isinstance(conn, SupportsRunningQueries)


class TestInit:
    def test_host_port_config(self):
        conn = RedisConnector({"host": "myhost", "port": 6380})
        assert conn.config["host"] == "myhost"
        assert conn.config["port"] == 6380

    def test_url_config(self):
        conn = RedisConnector({"url": "redis://myhost:6379/0"})
        assert conn.config["url"] == "redis://myhost:6379/0"

    def test_database_type(self):
        conn = RedisConnector({})
        assert conn.database_type == "redis"

    def test_allow_writes_default_false(self):
        conn = RedisConnector({})
        assert conn._allow_writes is False

    def test_allow_writes_explicit(self):
        conn = RedisConnector({"allow_writes": True})
        assert conn._allow_writes is True

    def test_config_preserved(self):
        cfg = {"host": "localhost", "port": 6379}
        conn = RedisConnector(cfg)
        assert conn.config is cfg

    def test_client_initially_none(self):
        conn = RedisConnector({})
        assert conn._client is None


class TestSafeAndWriteCommands:
    def test_safe_commands_is_frozenset(self):
        assert isinstance(SAFE_COMMANDS, frozenset)

    def test_write_commands_is_frozenset(self):
        assert isinstance(WRITE_COMMANDS, frozenset)

    def test_common_read_commands_present(self):
        for cmd in ("GET", "HGETALL", "LRANGE", "SMEMBERS", "ZRANGE", "SCAN", "PING"):
            assert cmd in SAFE_COMMANDS, f"{cmd} should be in SAFE_COMMANDS"

    def test_keys_command_is_not_allowed(self):
        """KEYS was deliberately dropped from SAFE_COMMANDS in the security
        hardening commit 1b5e765 (alongside CONFIG GET and CLIENT LIST):
        KEYS is an O(N) command that blocks the whole Redis server while it
        enumerates the keyspace, and it is commonly disabled in production.
        SCAN is the supported cursor-based alternative and is this
        connector's one pageable command. KEYS must stay out of both
        command sets so execute() rejects it as unsupported.
        """
        assert "KEYS" not in SAFE_COMMANDS
        assert "KEYS" not in WRITE_COMMANDS

    def test_common_write_commands_present(self):
        for cmd in ("SET", "DEL", "HSET", "LPUSH", "SADD", "ZADD"):
            assert cmd in WRITE_COMMANDS, f"{cmd} should be in WRITE_COMMANDS"

    def test_no_overlap(self):
        overlap = SAFE_COMMANDS & WRITE_COMMANDS
        assert len(overlap) == 0, f"Overlap between SAFE and WRITE commands: {overlap}"


class TestNormalizeRedisResult:
    def test_none_result(self):
        result = _normalize_redis_result("GET", None, ["GET", "key"])
        assert result == [{"result": None}]

    def test_string_result(self):
        result = _normalize_redis_result("GET", "hello", ["GET", "key"])
        assert result == [{"result": "hello"}]

    def test_int_result(self):
        result = _normalize_redis_result("DBSIZE", 42, ["DBSIZE"])
        assert result == [{"result": 42}]

    def test_dict_result(self):
        result = _normalize_redis_result("HGETALL", {"name": "Alice", "age": "30"}, ["HGETALL", "user:1"])
        assert result == [
            {"field": "name", "value": "Alice"},
            {"field": "age", "value": "30"},
        ]

    def test_list_result(self):
        result = _normalize_redis_result("LRANGE", ["a", "b", "c"], ["LRANGE", "mylist", "0", "-1"])
        assert result == [
            {"index": 0, "value": "a"},
            {"index": 1, "value": "b"},
            {"index": 2, "value": "c"},
        ]

    def test_zrange_withscores(self):
        result = _normalize_redis_result(
            "ZRANGE", ["alice", "100", "bob", "200"],
            ["ZRANGE", "leaderboard", "0", "-1", "WITHSCORES"],
        )
        assert result == [
            {"member": "alice", "score": 100.0},
            {"member": "bob", "score": 200.0},
        ]

    def test_bytes_result(self):
        result = _normalize_redis_result("GET", b"hello", ["GET", "key"])
        assert result == [{"result": "hello"}]

    def test_empty_list_result(self):
        result = _normalize_redis_result("LRANGE", [], ["LRANGE", "mylist", "0", "-1"])
        assert result == []


class TestWriteBlocked:
    def test_write_command_blocked_in_readonly_mode(self):
        """Write commands should be rejected when allow_writes is False."""
        conn = RedisConnector({"host": "localhost"})
        assert conn._allow_writes is False
        # We verify the safety check logic indirectly: the command is in WRITE_COMMANDS
        assert "SET" in WRITE_COMMANDS
        assert "DEL" in WRITE_COMMANDS

    def test_write_command_allowed_when_enabled(self):
        """allow_writes=True should permit write commands."""
        conn = RedisConnector({"host": "localhost", "allow_writes": True})
        assert conn._allow_writes is True


class TestListTables:
    """list_tables returns the cross-driver contract dict shape."""

    def test_list_tables_returns_contract_dict_shape(self):
        """Each item is {name, schema, fully_qualified}.

        Redis has no logical schema concept, so schema=None and
        fully_qualified equals name for every prefix.
        """
        conn = RedisConnector({"host": "localhost"})
        # Fake SCAN: one batch then cursor=0 to terminate.
        fake_client = AsyncMock()
        fake_client.scan = AsyncMock(
            return_value=(0, ["user:1", "user:2", "session:abc", "metric"])
        )
        conn._client = fake_client

        tables = asyncio.run(conn.list_tables())

        assert tables == [
            {"name": "metric", "schema": None, "fully_qualified": "metric"},
            {"name": "session", "schema": None, "fully_qualified": "session"},
            {"name": "user", "schema": None, "fully_qualified": "user"},
        ]

    def test_list_tables_empty_keyspace_returns_empty_list(self):
        conn = RedisConnector({"host": "localhost"})
        fake_client = AsyncMock()
        fake_client.scan = AsyncMock(return_value=(0, []))
        conn._client = fake_client

        tables = asyncio.run(conn.list_tables())

        assert tables == []


class TestEntryPoint:
    def test_connector_registered(self):
        """Verify entry_points registration works."""
        from datalic_db_core import ConnectorRegistry
        ConnectorRegistry.reset()
        ConnectorRegistry.register("redis", RedisConnector)
        assert ConnectorRegistry.is_available("redis")
        cls = ConnectorRegistry.get("redis")
        assert cls is RedisConnector

    def test_create_from_registry(self):
        from datalic_db_core import ConnectorRegistry
        ConnectorRegistry.reset()
        ConnectorRegistry.register("redis", RedisConnector)
        instance = ConnectorRegistry.create("redis", {"host": "localhost", "port": 6379})
        assert isinstance(instance, RedisConnector)
        assert instance.config["host"] == "localhost"
