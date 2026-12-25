"""
Redis connector — wraps redis.asyncio with datalic-db-core unified interface.

New implementation. 
Redis is command-based, not query-based — unique architecture.
"""

from __future__ import annotations

import json
import logging
import time
from typing import Any

import redis.asyncio as aioredis

from datalic_db_core import (
    ColumnStats,
    DatabaseStats,
    QueryResponse,
    classify_result_columns_sql,
)
from datalic_db_core.security import REDIS_DANGEROUS_COMMANDS as _CORE_DANGEROUS

from datalic_db_core.read_only import (
    READ_ONLY_ERROR_MSG,
    ReadOnlyViolationError,
)

from datalic_redis.authoring import AUTHORING_GUIDANCE
from datalic_redis.access_policy import RedisAccessPolicyMixin
from datalic_redis.counts import RedisRowCountMixin
from datalic_redis.key_groups import group_key_types, key_columns
from datalic_redis.objects import RedisObjectListMixin
from datalic_redis.writeback import RedisWriteMixin

from datalic_redis.prep import RedisPrepMixin
from datalic_redis.vector_search import RedisVectorSearchMixin


logger = logging.getLogger(__name__)

# Read-only commands (safe, always allowed)
SAFE_COMMANDS = frozenset({
    "GET", "MGET", "STRLEN", "GETRANGE",
    "HGET", "HGETALL", "HMGET", "HKEYS", "HVALS", "HLEN", "HEXISTS",
    "LRANGE", "LLEN", "LINDEX",
    "SMEMBERS", "SISMEMBER", "SCARD", "SINTER", "SUNION", "SDIFF",
    "ZRANGE", "ZRANGEBYSCORE", "ZSCORE", "ZCARD", "ZCOUNT", "ZRANK",
    "ZREVRANGE", "ZREVRANGEBYSCORE", "ZREVRANK",
    "JSON.GET", "JSON.MGET", "JSON.TYPE", "JSON.ARRLEN", "JSON.OBJKEYS", "JSON.OBJLEN",
    "XRANGE", "XREVRANGE", "XLEN", "XINFO",
    "FT.SEARCH", "FT.AGGREGATE", "FT.INFO", "FT.TAGVALS",
    "TYPE", "TTL", "PTTL", "EXISTS", "DBSIZE", "SCAN",
    "INFO", "SLOWLOG GET",
    # Bytes one key occupies — a read; the driver's own column stats use it.
    "MEMORY USAGE",
    "PING", "ECHO", "TIME",
})

# The item count of a key, by its Redis type.
_LENGTH_COMMANDS = {
    "hash": "HLEN", "list": "LLEN", "set": "SCARD", "zset": "ZCARD", "stream": "XLEN",
}

# Write commands (blocked by default, require --allow-writes)
WRITE_COMMANDS = frozenset({
    "SET", "MSET", "DEL", "UNLINK", "EXPIRE", "PEXPIRE", "RENAME",
    "HSET", "HDEL", "HMSET",
    "LPUSH", "RPUSH", "LPOP", "RPOP", "LSET", "LTRIM",
    "SADD", "SREM", "SPOP",
    "ZADD", "ZREM", "ZINCRBY",
    "JSON.SET", "JSON.DEL", "JSON.NUMINCRBY",
    "XADD", "XTRIM", "XDEL",
    "FLUSHDB", "FLUSHALL",
})


class RedisConnector(
    RedisObjectListMixin,
    RedisRowCountMixin,
    RedisWriteMixin,
    RedisPrepMixin,
    RedisVectorSearchMixin,
    RedisAccessPolicyMixin,
):
    """
    Redis connector with full data structure operations.

    Unlike SQL databases, Redis is command-based.
    The execute() method accepts Redis commands as strings.
    """

    database_type = "redis"
    # Query-writing note db-core hands the query author for this dialect
    # (datalic_db_core.authoring_guidance); the text is this connector's.
    authoring_guidance = AUTHORING_GUIDANCE
    # A Redis/Valkey object is a single key name — no database, no schema (the
    # numbered logical DB is a connection setting, not part of a key's
    # identity). The access policy keys a grant on the object name alone and
    # rejects a grant authored with a schema.
    OBJECT_REF_LEVELS = 1

    def __init__(self, config: dict[str, Any]) -> None:
        self.config = config
        self._client: aioredis.Redis | None = None
        self._allow_writes = config.get("allow_writes", False)

    # --- Connection ---

    async def connect(self) -> None:
        if self._client is not None:
            return
        url = self.config.get("url")
        if url:
            self._client = aioredis.from_url(url, decode_responses=True)
        else:
            password = self.config.get("password")
            self._client = aioredis.Redis(
                host=self.config.get("host", "localhost"),
                port=self.config.get("port", 6379),
                username=self.config.get("username", "default") if password else None,
                password=password,
                db=self.config.get("db", 0),
                decode_responses=True,
                ssl=self.config.get("ssl", False),
                protocol=2,  # RESP2 for broader compatibility
            )
        await self._client.ping()

    async def disconnect(self) -> None:
        if self._client:
            await self._client.aclose()
            self._client = None

    async def test_connection(self) -> bool:
        try:
            if not self._client:
                await self.connect()
            return await self._client.ping()
        except Exception:
            return False

    # --- Schema (key-based discovery) ---

    async def list_tables(self, schema: str | None = None) -> list[dict[str, Any]]:
        """List key patterns with the contract ``{name, schema, fully_qualified}``.

        Redis has no logical schema — keys live in a single keyspace
        per DB. This driver groups keys by prefix and surfaces each
        prefix as a logical "table"; the prefix is the identifier the
        agent queries against. ``schema`` is ``None`` and
        ``fully_qualified`` equals ``name``, matching the contract for
        connectors without a logical scope.
        """
        patterns: dict[str, int] = {}
        cursor = 0
        scanned = 0
        while scanned < 10000:  # Limit scan to 10k keys
            cursor, keys = await self._client.scan(cursor=cursor, count=500)
            for key in keys:
                prefix = key.split(":")[0] if ":" in key else key
                patterns[prefix] = patterns.get(prefix, 0) + 1
            scanned += len(keys)
            if cursor == 0:
                break
        names = sorted(patterns.keys())
        return [
            {"name": n, "schema": None, "fully_qualified": n}
            for n in names
        ]

    async def describe_table(self, table: str, schema: str | None = None):
        """Describe a key or key pattern."""
        from datalic_db_core import SchemaResponse, ColumnInfo

        key_type = await self._client.type(table)
        columns = [ColumnInfo(name="key", data_type="string", native_type="string")]

        if key_type == "none":
            # Not a key: a listed prefix. Its keys are its columns (name = key,
            # type = Redis type) so the author's schema names the keys a read
            # can target and the command each one takes.
            groups = await group_key_types(self._client, table)
            if groups:
                group_cols = [
                    ColumnInfo(name=name, data_type=dtype, native_type=native)
                    for name, dtype, native in key_columns(groups)
                ]
                return SchemaResponse(
                    name=table, database_type=self.database_type, columns=group_cols,
                    table_type="KEY_PREFIX",
                )

        if key_type == "string":
            columns.append(ColumnInfo(name="value", data_type="string", native_type="string"))
        elif key_type == "hash":
            # Get field names from hash
            fields = await self._client.hkeys(table)
            for f in fields[:50]:
                columns.append(ColumnInfo(name=f, data_type="string", native_type="hash_field"))
        elif key_type == "list":
            columns.append(ColumnInfo(name="value", data_type="string", native_type="list_element"))
            columns.append(ColumnInfo(name="index", data_type="integer", native_type="integer"))
        elif key_type == "set":
            columns.append(ColumnInfo(name="member", data_type="string", native_type="set_member"))
        elif key_type == "zset":
            columns.append(ColumnInfo(name="member", data_type="string", native_type="zset_member"))
            columns.append(ColumnInfo(name="score", data_type="float", native_type="double"))
        elif key_type == "stream":
            columns.append(ColumnInfo(name="id", data_type="string", native_type="stream_id"))
            columns.append(ColumnInfo(name="fields", data_type="json", native_type="stream_entry"))

        # SchemaResponse has no free-form ``extra`` slot (passing one raised
        # TypeError, so describing any key failed on every Redis-family
        # server); the key's TTL is carried on the ``key`` column instead.
        ttl = await self._client.ttl(table)
        columns[0].description = (
            f"expires in {ttl}s" if ttl is not None and ttl >= 0 else "no expiry"
        )
        return SchemaResponse(
            name=table, database_type=self.database_type, columns=columns,
            table_type=key_type.upper(),
        )

    # --- Query (Redis commands) ---

    async def execute_query(self, *args, **kwargs):
        """Legacy alias for :meth:`execute`, the db-core standard method name.

        Some callers use the older ``execute_query`` name; keep both so
        neither path breaks. Delegates verbatim — same args, same result.
        """
        return await self.execute(*args, **kwargs)

    async def execute(
        self, query: str | dict | list, max_rows: int = 1000, timeout_seconds: int | None = None,
        cursor: str | None = None,
    ) -> QueryResponse:
        """
        Execute a Redis command.

        Examples:
            "GET user:1"
            "HGETALL session:abc"
            "LRANGE queue 0 -1"
            "ZRANGE leaderboard 0 9 WITHSCORES"
            "FT.SEARCH idx-users '@name:John'"

        ``cursor`` pages a ``SCAN`` result. Redis SCAN is not offset-addressable
        — it hands back its own opaque cursor each call — so the grid threads
        that token instead of an ``offset``: the returned
        :attr:`QueryResponse.next_cursor` is fed back here as ``cursor`` to fetch
        the next batch of keys. Non-SCAN commands return a single bounded page
        and ignore ``cursor``.
        """
        if not isinstance(query, str):
            raise ValueError("Redis requires command string")

        parts = query.strip().split()
        if not parts:
            raise ValueError("Empty command")

        cmd = parts[0].upper()
        # Two-word commands
        if len(parts) > 1 and f"{cmd} {parts[1].upper()}" in SAFE_COMMANDS | WRITE_COMMANDS:
            cmd = f"{cmd} {parts[1].upper()}"

        # Block dangerous commands via security module
        if cmd in _CORE_DANGEROUS:
            raise ValueError(f"Blocked dangerous command: {cmd}")

        # Safety check
        if cmd in WRITE_COMMANDS and not self._allow_writes:
            raise ValueError(
                f"Write command '{cmd}' blocked (read-only mode). "
                "Set allow_writes=True in config to enable."
            )
        if cmd not in SAFE_COMMANDS and cmd not in WRITE_COMMANDS:
            raise ValueError(f"Unknown or unsupported command: {cmd}")

        start = time.perf_counter()

        # SCAN is the one pageable command: thread the opaque cursor and surface
        # the next one so the grid can walk the whole keyspace.
        if cmd == "SCAN":
            rows, next_cursor = await self._scan_page(parts, max_rows, cursor)
            elapsed = int((time.perf_counter() - start) * 1000)
            columns = list(rows[0].keys()) if rows else ["key"]
            return QueryResponse(
                columns=columns, rows=rows, row_count=len(rows),
                execution_time_ms=elapsed, database_type=self.database_type,
                query=query, query_type="redis_command",
                truncated=next_cursor is not None, next_cursor=next_cursor,
            )

        result = await self._client.execute_command(*parts)
        elapsed = int((time.perf_counter() - start) * 1000)

        # Normalize result to QueryResponse
        rows = _normalize_redis_result(cmd, result, parts)

        columns = list(rows[0].keys()) if rows else ["result"]
        return QueryResponse(
            columns=columns, rows=rows, row_count=len(rows),
            execution_time_ms=elapsed, database_type=self.database_type,
            query=query, query_type="redis_command",
        )

    @staticmethod
    def _parse_scan_opts(parts: list[str]) -> tuple[str | None, str | None]:
        """Pull the MATCH pattern and TYPE filter out of a ``SCAN`` command.

        ``SCAN cursor [MATCH pattern] [COUNT n] [TYPE t]``. The user's positional
        cursor (parts[1]) is ignored — the grid's threaded cursor takes its
        place — and COUNT is replaced by the page size. Returns ``(match, type)``.
        """
        match: str | None = None
        type_filter: str | None = None
        i = 2  # skip "SCAN" and the user's positional cursor
        while i < len(parts):
            kw = parts[i].upper()
            if kw == "MATCH" and i + 1 < len(parts):
                match = parts[i + 1]
                i += 2
            elif kw == "TYPE" and i + 1 < len(parts):
                type_filter = parts[i + 1]
                i += 2
            elif kw == "COUNT" and i + 1 < len(parts):
                i += 2  # honored as the page size below, not as typed
            else:
                i += 1
        return match, type_filter

    async def _scan_page(
        self, parts: list[str], max_rows: int, cursor: str | None
    ) -> tuple[list[dict], str | None]:
        """One SCAN batch: keys as rows plus the opaque next cursor.

        ``cursor`` is the token from the prior page (None/"" → start at 0). The
        returned next cursor is ``None`` when SCAN signals completion (cursor 0),
        which is what tells the grid there is no further page.
        """
        match, type_filter = self._parse_scan_opts(parts)
        scan_kwargs: dict[str, Any] = {
            "cursor": int(cursor) if cursor else 0,
            "count": max_rows,
        }
        if match is not None:
            scan_kwargs["match"] = match
        if type_filter is not None:
            scan_kwargs["_type"] = type_filter
        next_cursor_int, keys = await self._client.scan(**scan_kwargs)
        rows = [{"key": _decode_key(k)} for k in keys]
        next_cursor = str(next_cursor_int) if int(next_cursor_int) != 0 else None
        return rows, next_cursor

    async def count_query(self, query: str | dict | list) -> int:
        """Exact key count for a SCAN result (datalic_db_core.SupportsQueryCount).

        Turns the grid's paged footer into an exact total. SCAN with no pattern
        (or ``*``) is the whole keyspace — DBSIZE answers in O(1). A narrowing
        MATCH pattern needs a full SCAN enumeration; that is non-atomic (keys may
        be added/removed mid-scan), so the total is the exact count at scan time.
        Only SCAN is countable — a single-result command (GET, HGETALL) has no
        meaningful "total", so this raises rather than fabricate one.
        """
        if not isinstance(query, str):
            raise ValueError("Redis requires command string")
        parts = query.strip().split()
        if not parts:
            raise ValueError("Empty command")
        if parts[0].upper() != "SCAN":
            raise ValueError(
                f"Redis can only count a SCAN result, not {parts[0].upper()!r}"
            )
        match, type_filter = self._parse_scan_opts(parts)
        if match in (None, "*") and type_filter is None:
            return int(await self._client.dbsize())
        total = 0
        cur = 0
        while True:
            kwargs: dict[str, Any] = {"cursor": cur, "count": 1000}
            if match is not None:
                kwargs["match"] = match
            if type_filter is not None:
                kwargs["_type"] = type_filter
            cur, batch = await self._client.scan(**kwargs)
            total += len(batch)
            if int(cur) == 0:
                break
        return total

    # --- Column Stats (Semantic Layer) ---

    async def get_column_stats(
        self, table: str, schema: str | None = None
    ) -> dict[str, ColumnStats]:
        """
        Get statistics for a Redis key pattern by sampling matching keys.

        'table' is a key prefix (e.g., "user", "session").
        Scans keys matching prefix:* and collects type/value stats.
        """
        result: dict[str, ColumnStats] = {}

        # Count keys matching this prefix pattern
        pattern = f"{table}:*"
        cursor = 0
        keys: list[str] = []
        while len(keys) < 500:
            cursor, batch = await self._client.scan(cursor=cursor, match=pattern, count=500)
            keys.extend(batch)
            if cursor == 0:
                break

        # Also check if table itself is a key
        if await self._client.exists(table):
            keys.append(table)

        total_keys = len(keys)
        if total_keys == 0:
            return result

        # Analyze key types
        type_counts: dict[str, int] = {}
        sample_keys = keys[:200]  # Limit sample
        for key in sample_keys:
            key_type = await self._client.type(key)
            type_counts[key_type] = type_counts.get(key_type, 0) + 1

        # Stats for "type" field
        type_stats = ColumnStats(total_count=total_keys)
        type_stats.distinct_count = len(type_counts)
        type_stats.is_categorical = True
        type_stats.sample_values = [
            {"value": t, "count": int(c / len(sample_keys) * total_keys),
             "pct": round(c / len(sample_keys) * 100, 1)}
            for t, c in sorted(type_counts.items(), key=lambda x: -x[1])
        ]
        result["type"] = type_stats

        # TTL stats
        ttl_values = []
        for key in sample_keys[:100]:
            ttl = await self._client.ttl(key)
            ttl_values.append(ttl)

        ttl_stats = ColumnStats(total_count=total_keys)
        persistent = sum(1 for t in ttl_values if t == -1)
        no_key = sum(1 for t in ttl_values if t == -2)
        with_ttl = [t for t in ttl_values if t > 0]
        ttl_stats.distinct_count = len(set(ttl_values))
        ttl_stats.null_count = int(no_key / len(ttl_values) * total_keys) if ttl_values else 0
        if with_ttl:
            ttl_stats.min_value = min(with_ttl)
            ttl_stats.max_value = max(with_ttl)
            ttl_stats.avg_value = sum(with_ttl) / len(with_ttl)
        result["ttl"] = ttl_stats

        # Memory usage stats (sample)
        mem_values = []
        for key in sample_keys[:50]:
            try:
                mem = await self._client.memory_usage(key)
                if mem is not None:
                    mem_values.append(mem)
            except Exception:
                break

        if mem_values:
            mem_stats = ColumnStats(total_count=total_keys)
            mem_stats.distinct_count = len(set(mem_values))
            mem_stats.min_value = min(mem_values)
            mem_stats.max_value = max(mem_values)
            mem_stats.avg_value = sum(mem_values) / len(mem_values)
            result["memory_bytes"] = mem_stats

        return result

    # ------------------------------------------------------------------
    # analyze_column — virtual-column rich envelope
    # ------------------------------------------------------------------
    #
    # Redis has no native columns, so analyze_column targets one of the
    # synthetic columns that ``get_column_stats`` exposes:
    #   - "type"           — Redis value type for each key in the prefix
    #   - "ttl"            — TTL in seconds (-1 = persistent, -2 = absent)
    #   - "memory_bytes"   — MEMORY USAGE per key
    # If the agent passes a HASH-field name and ``table`` is a single
    # HASH key, we sample HGETALL and treat the field as the column.
    # ``where_clause`` is ignored — Redis SCAN has no predicate filter.
    # ------------------------------------------------------------------

    async def analyze_column(
        self,
        table: str,
        column: str,
        where_clause: str | None = None,
        top_n: int = 10,
        schema: str | None = None,
    ) -> dict[str, Any]:
        if not isinstance(column, str) or not column:
            raise ValueError(f"invalid column name: {column!r}")
        if top_n < 1 or top_n > 100:
            raise ValueError(f"top_n must be in [1, 100]; got {top_n}")

        await self.connect()

        envelope: dict[str, Any] = {
            "row_count": 0, "non_null_count": 0, "null_count": 0,
            "null_rate": 0.0, "distinct_count": 0, "cardinality_ratio": 0.0,
            "min": None, "max": None, "mean": None, "stddev": None,
            "top_values": None,
            "top_values_skipped_reason": None,
            "inferred_type": "unknown",
            "schema_type": None,
            "sampled": True,
        }

        # If the agent gave us a single HASH key, treat ``column`` as a
        # field name in that hash.
        try:
            if await self._client.exists(table):
                ktype = await self._client.type(table)
                if ktype == "hash":
                    val = await self._client.hget(table, column)
                    envelope["row_count"] = 1
                    envelope["non_null_count"] = 0 if val is None else 1
                    envelope["null_count"] = 1 - envelope["non_null_count"]
                    envelope["distinct_count"] = envelope["non_null_count"]
                    envelope["min"] = val
                    envelope["max"] = val
                    envelope["schema_type"] = "hash_field"
                    envelope["inferred_type"] = "string"
                    if val is not None:
                        envelope["top_values"] = [{"value": val, "count": 1}]
                    return envelope
        except Exception as e:  # noqa: BLE001
            logger.debug("[analyze_column] hash probe failed: %s", e)

        # A key column of a prefix (see describe_table): the key's own size,
        # read with the count command for its type.
        if column.startswith(f"{table}:"):
            if column.endswith("*"):
                envelope["schema_type"] = "key_pattern"
                envelope["top_values_skipped_reason"] = "a key family; its column type carries the key count"
                return envelope
            ktype = await self._client.type(column)
            counter = _LENGTH_COMMANDS.get(ktype)
            envelope["schema_type"] = ktype
            if counter is None:
                envelope["top_values_skipped_reason"] = f"a {ktype} key has no item count"
                return envelope
            n = int(await self._client.execute_command(counter, column))
            envelope.update({"row_count": n, "non_null_count": n, "sampled": False})
            envelope["top_values_skipped_reason"] = f"a {ktype} key; read it with the command for its type"
            return envelope

        # Otherwise: prefix scan + virtual column.
        pattern = f"{table}:*"
        cursor = 0
        keys: list[str] = []
        while len(keys) < 1000:
            cursor, batch = await self._client.scan(
                cursor=cursor, match=pattern, count=500
            )
            keys.extend(batch)
            if cursor == 0:
                break

        envelope["sample_size"] = len(keys)
        envelope["row_count"] = len(keys)
        if not keys:
            envelope["top_values_skipped_reason"] = (
                f"no keys match pattern '{pattern}'"
            )
            return envelope

        sample = keys[:200]
        if column == "type":
            from collections import Counter
            types: list[str] = []
            for k in sample:
                try:
                    types.append(await self._client.type(k))
                except Exception:
                    pass
            envelope["non_null_count"] = len(types)
            envelope["null_count"] = len(sample) - len(types)
            counter = Counter(types)
            envelope["distinct_count"] = len(counter)
            envelope["cardinality_ratio"] = (
                envelope["distinct_count"] / len(sample) if sample else 0.0
            )
            envelope["inferred_type"] = "string"
            envelope["schema_type"] = "redis_type"
            top = counter.most_common(top_n)
            scale = (
                len(keys) / len(sample) if sample else 1.0
            )
            envelope["top_values"] = [
                {"value": v, "count": int(c * scale)}
                for v, c in top
            ]
            if envelope["non_null_count"]:
                envelope["min"] = min(types)
                envelope["max"] = max(types)
            return envelope

        if column == "ttl":
            ttls: list[int] = []
            for k in sample:
                try:
                    ttls.append(int(await self._client.ttl(k)))
                except Exception:
                    pass
            with_ttl = [t for t in ttls if t > 0]
            persistent = sum(1 for t in ttls if t == -1)
            absent = sum(1 for t in ttls if t == -2)
            envelope["non_null_count"] = len(with_ttl)
            envelope["null_count"] = persistent + absent
            envelope["null_rate"] = (
                envelope["null_count"] / len(ttls) if ttls else 0.0
            )
            envelope["distinct_count"] = len(set(with_ttl))
            envelope["inferred_type"] = "numeric"
            envelope["schema_type"] = "ttl_seconds"
            if with_ttl:
                envelope["min"] = min(with_ttl)
                envelope["max"] = max(with_ttl)
                envelope["mean"] = sum(with_ttl) / len(with_ttl)
                if len(with_ttl) > 1:
                    m = envelope["mean"]
                    var = sum((x - m) ** 2 for x in with_ttl) / (len(with_ttl) - 1)
                    envelope["stddev"] = var ** 0.5
            envelope["top_values_skipped_reason"] = (
                "TTL is continuous numeric; top-N omitted"
            )
            return envelope

        if column == "memory_bytes":
            mems: list[int] = []
            for k in sample[:100]:
                try:
                    m = await self._client.memory_usage(k)
                    if m is not None:
                        mems.append(int(m))
                except Exception:
                    pass
            envelope["non_null_count"] = len(mems)
            envelope["null_count"] = len(sample[:100]) - len(mems)
            envelope["distinct_count"] = len(set(mems))
            envelope["inferred_type"] = "numeric"
            envelope["schema_type"] = "memory_bytes"
            if mems:
                envelope["min"] = min(mems)
                envelope["max"] = max(mems)
                envelope["mean"] = sum(mems) / len(mems)
                if len(mems) > 1:
                    m = envelope["mean"]
                    var = sum((x - m) ** 2 for x in mems) / (len(mems) - 1)
                    envelope["stddev"] = var ** 0.5
            envelope["top_values_skipped_reason"] = (
                "memory_bytes is continuous numeric; top-N omitted"
            )
            return envelope

        envelope["top_values_skipped_reason"] = (
            f"unknown virtual column '{column}'; supported: 'type', 'ttl', "
            f"'memory_bytes', or a HASH field when 'table' is a hash key"
        )
        envelope["inferred_type"] = "unknown"
        return envelope

    # --- Metadata ---

    def _format_version(self, info: dict[str, Any]) -> str:
        """Render the human version string from an ``INFO server`` dict.

        Subclasses for RESP-compatible forks override this to prefer their
        own version field (e.g. Valkey's ``valkey_version``) while reusing
        every other method unchanged.
        """
        return f"Redis {info.get('redis_version', 'unknown')}"

    async def get_version(self) -> str:
        info = await self._client.info("server")
        return self._format_version(info)

    async def get_database_stats(self) -> DatabaseStats:
        info = await self._client.info()
        memory = info.get("used_memory_human", "0B")
        memory_bytes = info.get("used_memory", 0)
        clients = info.get("connected_clients", 0)
        uptime = info.get("uptime_in_seconds", 0)

        # Count keys
        dbsize = await self._client.dbsize()

        return DatabaseStats(
            database_name=f"db{self.config.get('db', 0)}",
            database_type=self.database_type,
            version=self._format_version(info),
            total_size=memory, total_size_bytes=memory_bytes,
            table_count=dbsize,
            active_connections=clients,
            uptime=f"{uptime // 86400}d {(uptime % 86400) // 3600}h",
            extra={
                "used_memory_peak": info.get("used_memory_peak_human"),
                "total_commands_processed": info.get("total_commands_processed"),
                "keyspace_hits": info.get("keyspace_hits"),
                "keyspace_misses": info.get("keyspace_misses"),
            },
        )

    # ------------------------------------------------------------------
    # cohort_first_seen / repeat_purchase
    #
    # Redis is a key-value store. There is no native "id × time" pair
    # to aggregate over: a key like "user:42" is the id, but timestamps
    # live inside the *value* (HASH field, JSON property, Stream entry
    # ID, ZSET score, …) and the schema differs per app. Returning a
    # spurious result here would mislead the agent into authoring a
    # report on data that cannot actually answer the question.
    #
    # Instead we raise NotImplementedError with a message pointing the
    # agent at the connection's `exec_redis` tool. If a specific Redis
    # schema (e.g. JSON documents in RedisJSON) becomes a common report
    # target, a subclass connector can override this with a real impl.
    # ------------------------------------------------------------------

    async def cohort_first_seen(
        self,
        table: str,
        id_column: str,
        time_column: str,
    ) -> list[dict[str, Any]]:
        raise NotImplementedError(
            "cohort_first_seen is not supported on Redis connections — "
            "Redis stores no native (id, time) tuple to aggregate over "
            "(the schema lives inside the value, varies per app). "
            "Use exec_redis with a hand-authored sequence of HSCAN / "
            "ZRANGE / XRANGE commands that materializes the per-id "
            "first-seen pairs your data shape requires."
        )

    async def repeat_purchase(
        self,
        table: str,
        id_column: str,
        time_column: str,
    ) -> dict[str, Any]:
        raise NotImplementedError(
            "repeat_purchase is not supported on Redis connections — "
            "see cohort_first_seen for the reason. Use exec_redis."
        )

    # ------------------------------------------------------------------
    # Chart-axis classification. This
    # backend has no `_id`-style group-key convention that diverges
    # from SQL — Cypher / DynamoDB / Redis / InfluxDB result columns
    # follow the same identifier/metric/axis split. Delegate to the
    # SQL default; override later if a dialect-specific case appears.
    # ------------------------------------------------------------------

    def classify_result_columns(
        self,
        columns: list,
        rows: list,
    ):
        """Delegate to the SQL-family default."""
        return classify_result_columns_sql(columns, rows)

    # ------------------------------------------------------------------
    # Connection access control.
    #
    # Redis has no read/write keyword distinction in the wire protocol.
    # Every command is its own thing. The driver maintains an explicit
    # allowlist of read commands (SAFE_COMMANDS at module top); anything
    # not on the allowlist is rejected when read_only — that's stricter
    # than a denylist would be (default-deny over default-allow).
    # ------------------------------------------------------------------

    def enforce_read_only(self, query: str | list[str]) -> None:
        """Block destructive Redis commands on read-only.

        ``query`` is a Redis command — either:
          - a string (e.g., ``"GET key"``, ``"SET k v"``)
          - a list/tuple of args (``["GET", "key"]``)

        The first whitespace-separated token (or first list element) is
        the command name; multi-word commands (``CONFIG SET``,
        ``ACL SETUSER``, ``DEBUG SLEEP``, ``MODULE LOAD``) are detected
        by checking the first two tokens together against the dangerous
        set.

        Default-deny: a command is allowed iff it's in
        ``SAFE_COMMANDS``. Anything else — including unknown / vendor
        commands and Lua scripts (``EVAL``, ``EVALSHA``) — is blocked
        when read_only. This is the safe-by-default stance because
        Redis adds new commands frequently and we don't want them
        silently slipping through.

        Raises:
            ReadOnlyViolationError: when the command is not on the safe
                allowlist.
        """
        if isinstance(query, (list, tuple)):
            tokens = [str(t).upper() for t in query]
        else:
            tokens = query.strip().upper().split()

        if not tokens:
            return  # empty query — nothing to block

        cmd1 = tokens[0]
        cmd2 = " ".join(tokens[:2]) if len(tokens) >= 2 else None

        # Check multi-word dangerous commands first.
        if cmd2 and cmd2 in _CORE_DANGEROUS:
            raise ReadOnlyViolationError(READ_ONLY_ERROR_MSG)

        # Then single-word commands.
        if cmd1 in _CORE_DANGEROUS:
            raise ReadOnlyViolationError(READ_ONLY_ERROR_MSG)

        # Default-deny: only SAFE_COMMANDS pass.
        # Allow the multi-word safe variant too (e.g., "SLOWLOG GET").
        if cmd1 in SAFE_COMMANDS:
            return
        if cmd2 and cmd2 in SAFE_COMMANDS:
            return

        # Any other command (write, Lua script, ACL, etc.) is blocked.
        raise ReadOnlyViolationError(READ_ONLY_ERROR_MSG)

    async def introspect_scope(self) -> dict:
        """Introspect Redis "databases" + leaf objects.

        Redis has 16 logical databases per instance (numbered 0..15).
        ``INFO keyspace`` reports each one with key counts. The
        cross-dialect "database" maps to a Redis DB number (rendered as
        a string ``"db0"``, ``"db1"``, etc. for UI clarity).

        Redis "tables" are really keys with a prefix convention; we do
        NOT enumerate every key (impractical on production). Instead
        this surfaces the structurally distinct namespaces:
          - **Pub/Sub channels** (typed ``pubsub_channel``)
          - **Streams** (typed ``stream``)

        For Phase 3 wizards a future task can add a sample-keys
        endpoint with ``SCAN`` to populate the table picker. For now
        the wizard shows DB numbers only.
        """
        if self._client is None:
            await self.connect()
        assert self._client is not None  # for type checker

        databases: list[dict[str, Any]] = []
        objects: list[dict[str, Any]] = []

        # INFO keyspace returns lines like "db0:keys=42,expires=0,avg_ttl=0"
        info = await self._client.info("keyspace")
        for db_key, stats in info.items():
            # db_key like "db0", stats is a dict from redis-py.
            if not db_key.startswith("db"):
                continue
            try:
                db_num = int(db_key[2:])
            except ValueError:
                continue
            key_count = stats.get("keys", 0) if isinstance(stats, dict) else 0
            databases.append({
                "name": db_key,  # "db0" / "db1" / ...
                "schema_count": 1,  # Redis: no schema concept
                "table_count": key_count,
            })

        # Pub/Sub channels (active ones).
        try:
            channels = await self._client.pubsub_channels()
            for ch in channels:
                objects.append({
                    "database": f"db{self.config.get('db', 0)}",
                    "schema": None,
                    "name": ch,
                    "object_type": "pubsub_channel",
                    "is_writable_target": False,  # PUBLISH is a write but the channel itself is read-side
                    "is_federation_route": False,
                })
        except Exception as e:
            logger.warning("pubsub_channels failed: %s", e, exc_info=True)

        return {"databases": databases, "objects": objects}


class ValkeyConnector(RedisConnector):
    """Valkey connector — a thin key over the Redis driver.

    Valkey (the open-source Redis fork) speaks RESP, so ``redis[hiredis]``
    already works against it; the whole Redis command surface, key
    discovery, read-only guard, and access policy apply unchanged. The
    only deltas:

    - ``database_type`` is ``"valkey"`` so the platform can offer Valkey
      as its own connection kind.
    - Version strings read Valkey's own ``valkey_version`` field from
      ``INFO server``. Valkey also reports a compatibility
      ``redis_version`` (pinned at the fork point, not the real server
      version), so we prefer the native field and only fall back to
      ``redis_version`` when it is absent.
    """

    database_type = "valkey"

    def _format_version(self, info: dict[str, Any]) -> str:
        """Version from ``INFO server``: prefer ``valkey_version``.

        ``get_version()`` (inherited) reads ``INFO server`` and renders
        through this hook, so it returns ``"Valkey <x>"`` here — and so
        does :meth:`get_database_stats`.
        """
        version = info.get("valkey_version") or info.get("redis_version", "unknown")
        return f"Valkey {version}"


def dragonfly_version_number(raw: Any) -> str:
    """Strip Dragonfly's ``df-v`` decoration from its ``dragonfly_version`` field.

    ``INFO server`` reports ``dragonfly_version:df-v1.34.2``; the human
    version is ``1.34.2``. A value without the decoration passes through.
    """
    text = str(raw).strip()
    for prefix in ("df-", "v"):
        if text.lower().startswith(prefix):
            text = text[len(prefix):]
    return text or "unknown"


class DragonflyConnector(RedisConnector):
    """Dragonfly connector — a thin key over the Redis driver.

    Dragonfly is a multi-threaded RESP server. Every read command the Redis
    driver issues (SCAN, TYPE, HKEYS, MEMORY USAGE, INFO keyspace, SLOWLOG,
    PUBSUB CHANNELS) answers the same way, and its built-in search engine
    answers ``FT._LIST`` / ``FT.INFO`` / ``FT.SEARCH ... KNN``, so the
    inherited vector-search detection turns on by itself. The deltas:

    - ``database_type`` is ``"dragonfly"``.
    - Version strings read Dragonfly's own ``dragonfly_version`` field
      (``df-v1.34.2`` → ``Dragonfly 1.34.2``). Its ``redis_version`` is a
      compatibility number, not the server's version.
    """

    database_type = "dragonfly"

    def _format_version(self, info: dict[str, Any]) -> str:
        """Version from ``INFO server``: prefer ``dragonfly_version``."""
        raw = info.get("dragonfly_version")
        if raw:
            return f"Dragonfly {dragonfly_version_number(raw)}"
        logger.warning(
            "[dragonfly-connector] server did not report dragonfly_version; "
            "showing its redis_version instead"
        )
        return f"Dragonfly {info.get('redis_version', 'unknown')}"


class KeyDBConnector(RedisConnector):
    """KeyDB connector — a thin key over the Redis driver.

    KeyDB is a multi-threaded fork of Redis 6 and answers the whole Redis
    read surface unchanged. It ships no search module, so the inherited
    ``detect_vector_search`` gets no answer to ``FT._LIST`` and the
    connection reports no vector capability — the same per-server
    detection as plain Redis, never a guess. The deltas:

    - ``database_type`` is ``"keydb"``.
    - Version strings are labelled ``KeyDB``. KeyDB keeps the Redis field
      name: ``redis_version`` in ``INFO server`` IS the KeyDB release
      (6.3.x), not a compatibility number.
    """

    database_type = "keydb"

    def _format_version(self, info: dict[str, Any]) -> str:
        """Version from ``INFO server``'s ``redis_version``, labelled KeyDB."""
        return f"KeyDB {info.get('redis_version', 'unknown')}"


# --- Helpers ---

def _decode_key(key: Any) -> str:
    """Render a SCAN key as a string. redis-py yields ``bytes`` when the client
    isn't in decode_responses mode; decode defensively so a key never reaches a
    JSON/UI render path as a raw bytes repr."""
    if isinstance(key, bytes):
        return key.decode("utf-8", errors="replace")
    return key if isinstance(key, str) else str(key)


def _json_object(text: str) -> dict | None:
    """The top-level fields of ``text`` when it is a JSON object, else ``None``.

    Nested values (lists, objects) stay as compact JSON text so every cell is
    a scalar.
    """
    stripped = text.strip()
    if not stripped.startswith("{"):
        return None
    try:
        parsed = json.loads(stripped)
    except ValueError:
        return None
    if not isinstance(parsed, dict) or not parsed:
        return None
    return {
        str(k): (json.dumps(v, separators=(",", ":")) if isinstance(v, (dict, list)) else v)
        for k, v in parsed.items()
    }


def _normalize_redis_result(cmd: str, result: Any, parts: list[str]) -> list[dict]:
    """Convert Redis command result to list[dict] format."""
    if result is None:
        return [{"result": None}]

    if isinstance(result, str) and cmd == "GET":
        obj = _json_object(result)
        if obj is not None:
            # A string key holding a JSON object: its fields are the row's
            # columns, so a figure inside it is a cell, not buried in text.
            return [obj]

    if isinstance(result, (str, int, float)):
        return [{"result": result}]

    if isinstance(result, bytes):
        return [{"result": result.decode("utf-8", errors="replace")}]

    if isinstance(result, (set, frozenset)):
        # SMEMBERS / SINTER / SUNION / SDIFF: redis-py returns a Python set.
        # Without this branch it fell through to str(result) — one row holding
        # the set's repr instead of one row per member. Sorted for a stable grid.
        return [{"member": m} for m in sorted(result, key=str)] or [{"result": None}]

    if isinstance(result, dict):
        # HGETALL, INFO sections
        return [{"field": k, "value": v} for k, v in result.items()]

    if isinstance(result, (list, tuple)):
        if cmd in ("ZRANGE", "ZRANGEBYSCORE", "ZREVRANGE", "ZREVRANGEBYSCORE") and "WITHSCORES" in " ".join(parts).upper():
            # Pairs: [member, score, member, score, ...]
            rows = []
            for i in range(0, len(result) - 1, 2):
                rows.append({"member": result[i], "score": float(result[i + 1])})
            return rows or [{"result": None}]

        if cmd == "HGETALL":
            # Alternating key/value
            rows = []
            for i in range(0, len(result) - 1, 2):
                rows.append({"field": result[i], "value": result[i + 1]})
            return rows or [{"result": None}]

        # Generic list
        return [{"index": i, "value": v} for i, v in enumerate(result)]

    return [{"result": str(result)}]
