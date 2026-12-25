"""Tests for the KeyDB connector key.

KeyDB is a multi-threaded Redis 6 fork that answers the Redis read surface
unchanged, so KeyDBConnector is a thin subclass of RedisConnector. What these
tests pin: the connector identity, the version label (KeyDB keeps the
``redis_version`` field name for its own release number), and that a KeyDB
without a search module reports no vector capability and refuses a search
plainly instead of composing one.

The live test at the bottom runs against a real KeyDB when ``KEYDB_TEST_URL``
is set (for example ``redis://127.0.0.1:26382`` with the container from
``keydb/examples/docker-compose.yml``) and skips otherwise.
"""

from __future__ import annotations

import asyncio
import os
from unittest.mock import AsyncMock

import pytest

from datalic_db_core import (
    AccessPolicy,
    ObjectPolicy,
    ObjectRef,
    Permission,
    VECTOR_NONE,
    VectorSearchUnsupported,
)
from datalic_db_core.read_only import ReadOnlyViolationError
from datalic_redis import KeyDBConnector, RedisConnector

REVIEWS = ObjectRef(database="redis", name="reviews")


def _run(coro):
    return asyncio.new_event_loop().run_until_complete(coro)


def _with_info(info: dict) -> KeyDBConnector:
    conn = KeyDBConnector({"host": "localhost"})
    client = AsyncMock()
    client.info = AsyncMock(return_value=info)
    conn._client = client
    return conn


class _NoSearchClient:
    """A KeyDB: no search module, so the index listing is an unknown command."""

    async def execute_command(self, *args):
        raise RuntimeError(f"unknown command '{args[0]}'")


def test_database_type_is_keydb():
    """The key the platform offers for KeyDB connections."""
    assert KeyDBConnector.database_type == "keydb"
    assert issubclass(KeyDBConnector, RedisConnector)


def test_version_is_labelled_keydb():
    """KeyDB's redis_version IS its release number."""
    assert _run(_with_info({"redis_version": "6.3.4"}).get_version()) == "KeyDB 6.3.4"


def test_version_unknown_when_field_absent():
    """A missing field renders as unknown, never as a Redis label."""
    assert _run(_with_info({}).get_version()) == "KeyDB unknown"


def test_database_stats_report_keydb_identity():
    """Stats render through the same version hook."""
    conn = _with_info({
        "redis_version": "6.3.4", "used_memory_human": "1M", "used_memory": 1,
        "connected_clients": 1, "uptime_in_seconds": 10,
    })
    conn._client.dbsize = AsyncMock(return_value=2)
    stats = _run(conn.get_database_stats())
    assert (stats.database_type, stats.version) == ("keydb", "KeyDB 6.3.4")


def test_no_search_module_means_no_vector_capability_and_a_plain_refusal():
    """Without FT._LIST the connection says none, and a search is refused
    before any command is composed."""
    conn = KeyDBConnector({"host": "localhost"})
    conn._search_module = None
    conn._search_index_cache = None
    conn._client = _NoSearchClient()  # type: ignore[assignment]
    assert _run(conn.detect_vector_search()) == {}
    assert conn.VECTOR_SEARCH_MODE == VECTOR_NONE
    policy = AccessPolicy(
        objects={REVIEWS: ObjectPolicy(permission=Permission.READ)},
        default_permission=Permission.NONE,
    )
    with pytest.raises(VectorSearchUnsupported):
        _run(conn.search_vector(REVIEWS, [1.0, 0.0], policy, ["body", "embedding"], "embedding"))


def test_read_only_guard_is_inherited():
    """Writes are refused exactly as on Redis."""
    with pytest.raises(ReadOnlyViolationError):
        KeyDBConnector({"host": "localhost"}).enforce_read_only("SET k v")


# --- live --------------------------------------------------------------------

LIVE_URL = os.environ.get("KEYDB_TEST_URL")
live = pytest.mark.skipif(not LIVE_URL, reason="set KEYDB_TEST_URL to run against a real KeyDB")


@live
def test_live_keydb_version_reads_and_no_vector_capability():
    """Against a real KeyDB: version label, a describe and a read, no vector search."""
    import redis

    raw = redis.Redis.from_url(LIVE_URL)
    raw.hset("datalic:live:user", mapping={"name": "Alice"})

    async def go():
        conn = KeyDBConnector({"url": LIVE_URL})
        await conn.connect()
        try:
            version = await conn.get_version()
            schema = await conn.describe_table("datalic:live:user")
            rows = (await conn.execute("HGETALL datalic:live:user")).rows
            await conn.detect_vector_search()
            return version, [c.name for c in schema.columns], rows, conn.VECTOR_SEARCH_MODE
        finally:
            await conn.disconnect()

    try:
        version, cols, rows, mode = _run(go())
    finally:
        raw.delete("datalic:live:user")
    assert version.startswith("KeyDB 6.")
    assert cols == ["key", "name"]
    assert {"field": "name", "value": "Alice"} in rows
    assert mode == VECTOR_NONE
