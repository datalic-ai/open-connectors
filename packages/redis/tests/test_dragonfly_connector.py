"""Tests for the Dragonfly connector key.

Dragonfly speaks RESP and answers the Redis read surface plus its own built-in
search engine, so DragonflyConnector is a thin subclass of RedisConnector. What
these tests pin: the connector identity, the version string (Dragonfly's own
``dragonfly_version`` field, not the compatibility ``redis_version``), the
FT.INFO reply shape Dragonfly returns, and that vector capability is detected
per server rather than assumed.

The live test at the bottom runs against a real Dragonfly when
``DRAGONFLY_TEST_URL`` is set (for example ``redis://127.0.0.1:26381`` with the
container from ``dragonfly/examples/docker-compose.yml``) and skips otherwise.
"""

from __future__ import annotations

import asyncio
import os
import struct
from unittest.mock import AsyncMock

import pytest

from datalic_db_core import (
    AccessPolicy,
    ObjectPolicy,
    ObjectRef,
    Permission,
    VECTOR_NATIVE,
    VECTOR_NONE,
)
from datalic_redis import DragonflyConnector, RedisConnector
from datalic_redis.connector import dragonfly_version_number
from datalic_redis.vector_search import _parse_index_info

REVIEWS = ObjectRef(database="redis", name="reviews")
TENANT_FILTER = '{"key_prefix_template": ["tenant", "acme", "reviews"]}'

#: An FT.INFO reply exactly as Dragonfly 1.34 returns it: a single ``prefix``
#: string (not a ``prefixes`` array) and attributes without vector parameters.
DRAGONFLY_FT_INFO = [
    "index_name", "reviews_idx",
    "index_definition", ["key_type", "HASH", "prefix", "tenant:acme:reviews:"],
    "attributes", [
        ["identifier", "body", "attribute", "body", "type", "TEXT"],
        ["identifier", "embedding", "attribute", "embedding", "type", "VECTOR"],
    ],
    "num_docs", 3,
]


def _run(coro):
    return asyncio.new_event_loop().run_until_complete(coro)


def _with_info(info: dict) -> DragonflyConnector:
    conn = DragonflyConnector({"host": "localhost"})
    client = AsyncMock()
    client.info = AsyncMock(return_value=info)
    conn._client = client
    return conn


class _SearchClient:
    """A Dragonfly that answers the index listing and records the search sent."""

    def __init__(self) -> None:
        self.sent: list = []

    async def execute_command(self, *args):
        name = str(args[0]).upper()
        if name == "FT._LIST":
            return ["reviews_idx"]
        if name == "FT.INFO":
            return DRAGONFLY_FT_INFO
        self.sent = list(args)
        return [1, "tenant:acme:reviews:1", ["body", "fast", "__datalic_vector_distance", "0.1"]]


def test_database_type_is_dragonfly():
    """The key the platform offers for Dragonfly connections."""
    assert DragonflyConnector.database_type == "dragonfly"
    assert issubclass(DragonflyConnector, RedisConnector)


@pytest.mark.parametrize(
    "raw, expected",
    [("df-v1.34.2", "1.34.2"), ("v1.2.0", "1.2.0"), ("1.0.0", "1.0.0"), ("", "unknown")],
)
def test_dragonfly_version_number_strips_decoration(raw, expected):
    """``df-v`` is decoration around the release number."""
    assert dragonfly_version_number(raw) == expected


def test_version_prefers_dragonfly_version():
    """The compat redis_version (7.4.0) is not Dragonfly's release."""
    conn = _with_info({"dragonfly_version": "df-v1.34.2", "redis_version": "7.4.0"})
    assert _run(conn.get_version()) == "Dragonfly 1.34.2"


def test_version_falls_back_to_redis_version_and_says_so(caplog):
    """A server without the native field is still labelled, and the gap is logged."""
    conn = _with_info({"redis_version": "7.4.0"})
    assert _run(conn.get_version()) == "Dragonfly 7.4.0"
    assert "dragonfly_version" in caplog.text


def test_database_stats_report_dragonfly_identity():
    """Stats render through the same version hook, so they never read 'Redis'."""
    conn = _with_info({
        "dragonfly_version": "df-v1.34.2", "redis_version": "7.4.0",
        "used_memory_human": "1M", "used_memory": 1, "connected_clients": 1,
        "uptime_in_seconds": 10,
    })
    conn._client.dbsize = AsyncMock(return_value=3)
    stats = _run(conn.get_database_stats())
    assert stats.database_type == "dragonfly"
    assert stats.version == "Dragonfly 1.34.2"


def test_ft_info_single_prefix_shape_is_read():
    """Dragonfly reports ``prefix`` (one string), not ``prefixes``. Symptom
    before the fix: the index looked unconfined, so every governed search
    under a key-prefix policy was refused on Dragonfly."""
    parsed = _parse_index_info(DRAGONFLY_FT_INFO)
    assert parsed == {
        "prefixes": ("tenant:acme:reviews:",),
        "vector_fields": ("embedding",),
    }


def test_ft_info_already_parsed_into_a_mapping_is_read():
    """redis-py hands FT.INFO back as a dict on URL-configured connections.
    Symptom before the fix: every index looked empty there, so a governed
    search by meaning was refused with "no index declares the field"."""
    info = {
        "index_name": "reviews_idx",
        "index_definition": {"key_type": "HASH", "prefix": "tenant:acme:reviews:"},
        "attributes": [["identifier", "embedding", "attribute", "embedding", "type", "VECTOR"]],
    }
    assert _parse_index_info(info) == {
        "prefixes": ("tenant:acme:reviews:",),
        "vector_fields": ("embedding",),
    }


def test_ft_info_prefixes_array_shape_still_read():
    """The RediSearch array shape is unchanged."""
    info = ["index_definition", ["key_type", "HASH", "prefixes", ["a:", "b:"]], "attributes", []]
    assert _parse_index_info(info)["prefixes"] == ("a:", "b:")


def test_vector_capability_is_detected_and_search_is_governed():
    """A Dragonfly answering FT._LIST is native, and its single-prefix index is
    accepted under a tenant policy whose prefix contains it."""
    conn = DragonflyConnector({"host": "localhost"})
    conn._search_module = None
    conn._search_index_cache = None
    conn._client = _SearchClient()  # type: ignore[assignment]
    assert conn.VECTOR_SEARCH_MODE == VECTOR_NONE
    policy = AccessPolicy(
        objects={REVIEWS: ObjectPolicy(permission=Permission.READ, row_filters=(TENANT_FILTER,))},
        default_permission=Permission.NONE,
    )
    res = _run(conn.search_vector(REVIEWS, [1.0, 0.0], policy, ["body", "embedding"], "embedding"))
    assert conn.VECTOR_SEARCH_MODE == VECTOR_NATIVE
    assert conn._client.sent[0] == "FT.SEARCH" and conn._client.sent[1] == "reviews_idx"
    assert res.database_type == "dragonfly"
    assert res.rows[0]["key"] == "tenant:acme:reviews:1"


# --- live --------------------------------------------------------------------

LIVE_URL = os.environ.get("DRAGONFLY_TEST_URL")
live = pytest.mark.skipif(not LIVE_URL, reason="set DRAGONFLY_TEST_URL to run against a real Dragonfly")


LIVE_FILTER = '{"key_prefix_template": ["tenant", "livetest", "reviews"]}'
LIVE_PREFIX = "tenant:livetest:reviews:"


@live
def test_live_dragonfly_version_reads_and_knn():
    """Against a real Dragonfly: version, a read, and a governed KNN search."""
    import redis

    raw = redis.Redis.from_url(LIVE_URL)
    raw.delete(LIVE_PREFIX + "1", LIVE_PREFIX + "2", "datalic:live:user")
    raw.hset("datalic:live:user", mapping={"name": "Alice"})
    raw.hset(LIVE_PREFIX + "1", mapping={"body": "near", "embedding": struct.pack("<2f", 1, 0)})
    raw.hset(LIVE_PREFIX + "2", mapping={"body": "far", "embedding": struct.pack("<2f", 0, 1)})
    try:
        raw.execute_command("FT.DROPINDEX", "datalic_live_idx")
    except redis.ResponseError:
        pass  # first run: no index yet
    raw.execute_command(
        "FT.CREATE", "datalic_live_idx", "ON", "HASH", "PREFIX", "1", LIVE_PREFIX,
        "SCHEMA", "body", "TEXT", "embedding", "VECTOR", "FLAT", "6",
        "TYPE", "FLOAT32", "DIM", "2", "DISTANCE_METRIC", "COSINE",
    )

    async def go():
        conn = DragonflyConnector({"url": LIVE_URL})
        await conn.connect()
        try:
            assert (await conn.get_version()).startswith("Dragonfly ")
            rows = (await conn.execute("HGETALL datalic:live:user")).rows
            assert {"field": "name", "value": "Alice"} in rows
            policy = AccessPolicy(
                objects={REVIEWS: ObjectPolicy(permission=Permission.READ, row_filters=(LIVE_FILTER,))},
                default_permission=Permission.NONE,
            )
            hits = await conn.search_vector(
                REVIEWS, [1.0, 0.1], policy, ["body", "embedding"], "embedding", top_k=2,
            )
            assert conn.VECTOR_SEARCH_MODE == VECTOR_NATIVE
            return hits.rows
        finally:
            await conn.disconnect()

    try:
        rows = _run(go())
    finally:
        raw.execute_command("FT.DROPINDEX", "datalic_live_idx")
        raw.delete(LIVE_PREFIX + "1", LIVE_PREFIX + "2", "datalic:live:user")
    assert [r["body"] for r in rows] == ["near", "far"]
