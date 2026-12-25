"""Pins Redis's `SupportsObjectList` object catalog.

Redis is a key-value store, so its object taxonomy has no schema: logical
databases (db0..dbN), the fixed value data structures (string/hash/list/set/
zset/stream), and loadable modules. This test pins that the connector advertises
exactly those three categories, lists each correctly from the native Redis
commands, and raises on an unknown category.
"""

import asyncio
from unittest.mock import AsyncMock

from datalic_db_core import DbObject, ObjectCategory, SupportsObjectList
from datalic_redis import RedisConnector


def _conn_with_client(**client_attrs) -> RedisConnector:
    conn = RedisConnector({"host": "localhost"})
    fake_client = AsyncMock()
    for name, value in client_attrs.items():
        setattr(fake_client, name, AsyncMock(return_value=value))
    conn._client = fake_client
    return conn


class TestSupportsObjectList:
    def test_redis_supports_object_list(self):
        conn = RedisConnector({"host": "localhost"})
        assert isinstance(conn, SupportsObjectList)

    def test_category_keys_and_order(self):
        conn = RedisConnector({"host": "localhost"})
        cats = asyncio.run(conn.list_object_categories())
        assert all(isinstance(c, ObjectCategory) for c in cats)
        assert [c.key for c in cats] == ["databases", "data_structures", "modules"]

    def test_only_data_structures_has_children(self):
        """A data-structure node expands to its keys; DBs and modules do not."""
        conn = RedisConnector({"host": "localhost"})
        cats = {c.key: c for c in asyncio.run(conn.list_object_categories())}
        assert cats["data_structures"].has_children is True
        assert cats["databases"].has_children is False
        assert cats["modules"].has_children is False


class TestListObjects:
    def test_unknown_category_raises(self):
        conn = RedisConnector({"host": "localhost"})
        try:
            asyncio.run(conn.list_objects("bogus"))
        except ValueError as e:
            assert "bogus" in str(e)
        else:
            raise AssertionError("list_objects('bogus') should raise ValueError")

    def test_databases_from_config_get(self):
        """CONFIG GET databases drives the count → db0..dbN-1."""
        conn = _conn_with_client(config_get={"databases": "4"})
        objs = asyncio.run(conn.list_objects("databases"))
        assert [o.name for o in objs] == ["db0", "db1", "db2", "db3"]
        assert all(isinstance(o, DbObject) for o in objs)
        assert all(o.category == "databases" and o.native_type == "DB" for o in objs)

    def test_databases_falls_back_to_keyspace_when_config_blocked(self):
        """CONFIG GET blocked → INFO keyspace lists the non-empty DBs."""
        conn = RedisConnector({"host": "localhost"})
        fake_client = AsyncMock()
        fake_client.config_get = AsyncMock(side_effect=Exception("CONFIG disabled"))
        fake_client.info = AsyncMock(return_value={
            "db2": {"keys": 5}, "db0": {"keys": 10},
        })
        conn._client = fake_client
        objs = asyncio.run(conn.list_objects("databases"))
        assert [o.name for o in objs] == ["db0", "db2"]

    def test_data_structures_are_the_six_fixed_types(self):
        conn = RedisConnector({"host": "localhost"})
        objs = asyncio.run(conn.list_objects("data_structures"))
        assert [o.name for o in objs] == ["string", "hash", "list", "set", "zset", "stream"]
        assert all(o.category == "data_structures" for o in objs)
        assert [o.native_type for o in objs] == [
            "STRING", "HASH", "LIST", "SET", "ZSET", "STREAM",
        ]

    def test_modules_from_module_list(self):
        conn = _conn_with_client(module_list=[
            {"name": "search", "ver": 20613},
            {"name": "ReJSON", "ver": 20407},
        ])
        objs = asyncio.run(conn.list_objects("modules"))
        assert [o.name for o in objs] == ["search", "ReJSON"]
        assert all(o.native_type == "MODULE" for o in objs)
        assert objs[0].meta["version"] == 20613

    def test_modules_empty_when_module_list_unsupported(self):
        """Older Redis lacks MODULE LIST — log + return [] (not a silent swallow)."""
        conn = RedisConnector({"host": "localhost"})
        fake_client = AsyncMock()
        fake_client.module_list = AsyncMock(side_effect=Exception("unknown command MODULE"))
        conn._client = fake_client
        objs = asyncio.run(conn.list_objects("modules"))
        assert objs == []
