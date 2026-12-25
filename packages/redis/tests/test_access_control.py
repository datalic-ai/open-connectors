"""Connection access control tests.

Pins the per-dialect destructive surface.

Redis is unique: no read/write keyword distinction in the wire protocol.
The driver maintains an explicit allowlist of read commands; anything
not on it is rejected when read_only.
"""

from __future__ import annotations

import pytest
from datalic_db_core.read_only import ReadOnlyViolationError

from datalic_redis import RedisConnector


# ─── enforce_read_only — explicit-deny via allowlist ────────


class TestEnforceReadOnlyAllowlist:
    """Allowlist commands pass through; everything else is blocked."""

    @pytest.mark.parametrize(
        "cmd",
        [
            "GET key",
            "MGET k1 k2",
            "EXISTS key",
            "TYPE key",
            "TTL key",
            "DBSIZE",
            "INFO",
            "INFO keyspace",
            "PING",
            "ECHO hello",
            "TIME",
            "SCAN 0",
            "HGETALL myhash",
            "HMGET myhash f1 f2",
            "LRANGE mylist 0 -1",
            "SMEMBERS myset",
            "ZRANGE myzset 0 -1",
            "ZSCORE myzset member",
            "XRANGE stream - +",
            "XLEN stream",
            "XINFO STREAM stream",
            "JSON.GET k path",
            "FT.SEARCH idx query",
            "STRLEN key",
            "GETRANGE key 0 5",
            "SLOWLOG GET",  # multi-word safe
        ],
    )
    def test_safe_allowed(self, cmd: str) -> None:
        c = RedisConnector({"host": "localhost"})
        c.enforce_read_only(cmd)  # must not raise


class TestEnforceReadOnlyWriteCommands:
    """Write commands blocked when read_only."""

    @pytest.mark.parametrize(
        "cmd",
        [
            "SET key value",
            "MSET k1 v1 k2 v2",
            "DEL key",
            "UNLINK key",
            "EXPIRE key 60",
            "RENAME old new",
            "HSET hash field value",
            "HDEL hash field",
            "LPUSH list value",
            "RPUSH list value",
            "LSET list 0 newval",
            "SADD set member",
            "SREM set member",
            "ZADD zset 1 member",
            "ZREM zset member",
            "XADD stream * key value",
            "XDEL stream id",
            "set key value",  # case-insensitive
            "JSON.SET k path '{}'",
        ],
    )
    def test_write_blocked(self, cmd: str) -> None:
        c = RedisConnector({"host": "localhost"})
        with pytest.raises(ReadOnlyViolationError):
            c.enforce_read_only(cmd)


class TestEnforceReadOnlyDangerous:
    """Dangerous admin commands always blocked when read_only."""

    @pytest.mark.parametrize(
        "cmd",
        [
            "FLUSHDB",
            "FLUSHALL",
            "CONFIG SET maxmemory 100mb",  # multi-word
            "CONFIG REWRITE",
            "DEBUG SLEEP 5",  # DoS
            "DEBUG OBJECT key",
            "SHUTDOWN",
            "SLAVEOF host port",
            "REPLICAOF host port",
            "MODULE LOAD /path/lib.so",
            "MODULE UNLOAD foo",
            "ACL SETUSER name on",
            "ACL DELUSER name",
        ],
    )
    def test_dangerous_blocked(self, cmd: str) -> None:
        """Admin DDL always blocked on read_only."""
        c = RedisConnector({"host": "localhost"})
        with pytest.raises(ReadOnlyViolationError):
            c.enforce_read_only(cmd)


class TestEnforceReadOnlyLuaScripts:
    """Lua scripts (EVAL/EVALSHA) — arbitrary code, always blocked."""

    @pytest.mark.parametrize(
        "cmd",
        [
            "EVAL \"return redis.call('GET', KEYS[1])\" 1 mykey",
            "EVALSHA sha1hash 1 mykey",
            "eval \"return 1\" 0",  # case-insensitive
        ],
    )
    def test_lua_blocked(self, cmd: str) -> None:
        """Lua scripts run arbitrary code; even if the
        script is read-only in intent, we can't statically verify it,
        so always block on read_only. Default-deny stance."""
        c = RedisConnector({"host": "localhost"})
        with pytest.raises(ReadOnlyViolationError):
            c.enforce_read_only(cmd)


class TestEnforceReadOnlyUnknown:
    """Default-deny: unknown / vendor commands blocked when read_only."""

    @pytest.mark.parametrize(
        "cmd",
        [
            "VENDORCMD foo bar",
            "FAKE.SOMETHING",
            "TS.ADD timeseries 1 1.0",  # Redis Time Series module write
            "GRAPH.QUERY g 'CREATE (:Person)'",  # RedisGraph mutation
        ],
    )
    def test_unknown_blocked(self, cmd: str) -> None:
        """Anything not on the SAFE_COMMANDS allowlist is
        blocked on read_only — including unknown/vendor/module
        commands that Redis adds frequently."""
        c = RedisConnector({"host": "localhost"})
        with pytest.raises(ReadOnlyViolationError):
            c.enforce_read_only(cmd)


class TestEnforceReadOnlyListInput:
    """`enforce_read_only` accepts list-of-args input too."""

    def test_list_safe_allowed(self) -> None:
        c = RedisConnector({"host": "localhost"})
        c.enforce_read_only(["GET", "mykey"])  # must not raise

    def test_list_write_blocked(self) -> None:
        c = RedisConnector({"host": "localhost"})
        with pytest.raises(ReadOnlyViolationError):
            c.enforce_read_only(["SET", "k", "v"])

    def test_list_multi_word_dangerous_blocked(self) -> None:
        c = RedisConnector({"host": "localhost"})
        with pytest.raises(ReadOnlyViolationError):
            c.enforce_read_only(["CONFIG", "SET", "maxmemory", "100mb"])


class TestEnforceReadOnlyEdgeCases:
    def test_empty_string_no_raise(self) -> None:
        """Empty input has nothing to block."""
        c = RedisConnector({"host": "localhost"})
        c.enforce_read_only("")
        c.enforce_read_only([])

    def test_whitespace_only_no_raise(self) -> None:
        c = RedisConnector({"host": "localhost"})
        c.enforce_read_only("   ")
