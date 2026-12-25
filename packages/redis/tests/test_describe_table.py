"""describe_table on every Redis-family key.

Symptom that motivated these tests: describe_table passed an ``extra=`` keyword
that SchemaResponse does not have, so describing any key raised TypeError on
Redis, Valkey, Dragonfly and KeyDB alike. The key's TTL now rides on the
``key`` column's description.
"""

from __future__ import annotations

import asyncio
from unittest.mock import AsyncMock

import pytest

from datalic_redis import DragonflyConnector, KeyDBConnector, RedisConnector, ValkeyConnector

ALL = pytest.mark.parametrize(
    "cls", [RedisConnector, ValkeyConnector, DragonflyConnector, KeyDBConnector]
)


def _describe(cls, ttl: int):
    conn = cls({"host": "localhost"})
    client = AsyncMock()
    client.type = AsyncMock(return_value="hash")
    client.hkeys = AsyncMock(return_value=["name", "plan"])
    client.ttl = AsyncMock(return_value=ttl)
    conn._client = client
    return asyncio.new_event_loop().run_until_complete(conn.describe_table("user:1"))


@ALL
def test_describe_hash_key_returns_fields_and_identity(cls):
    """Hash fields become columns; the response is labelled with the key's type."""
    schema = _describe(cls, -1)
    assert [c.name for c in schema.columns] == ["key", "name", "plan"]
    assert schema.table_type == "HASH"
    assert schema.database_type == cls.database_type
    assert schema.columns[0].description == "no expiry"


@ALL
def test_describe_reports_ttl_on_key_column(cls):
    """A key with an expiry says when it expires."""
    assert _describe(cls, 42).columns[0].description == "expires in 42s"
