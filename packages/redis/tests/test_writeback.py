"""Tests for Redis write-back (stubbed redis.asyncio client)."""

from __future__ import annotations

import asyncio

import pytest

from datalic_redis.writeback import RedisWriteMixin, WriteTargetSpec


def run(coro):
    return asyncio.run(coro)


class StubPipeline:
    def __init__(self, client):
        self._c = client
        self._ops: list = []

    def hset(self, key, mapping):
        self._ops.append((key, mapping))
        return self

    async def execute(self):
        for key, mapping in self._ops:
            self._c.store[key] = dict(mapping)


class StubRedis:
    def __init__(self, store=None):
        self.store: dict[str, dict] = store or {}

    async def scan_iter(self, match, count=100):
        import fnmatch
        for k in list(self.store.keys()):
            if fnmatch.fnmatch(k, match):
                yield k

    async def hgetall(self, key):
        return dict(self.store.get(key, {}))

    async def hset(self, key, mapping):
        self.store[key] = dict(mapping)
        return 1

    async def delete(self, *keys):
        for k in keys:
            self.store.pop(k, None)
        return len(keys)

    def pipeline(self):
        return StubPipeline(self)


class Harness(RedisWriteMixin):
    def __init__(self, store=None):
        self._client = StubRedis(store)


class TestRedisWriteBack:
    def test_supports(self):
        assert Harness().supports_write() == {"new", "replace", "in_place"}

    def test_new_writes_hashes(self):
        h = Harness()
        target = WriteTargetSpec(
            table="user",
            columns=(("id", "integer"), ("name", "string")),
            options={"id_column": "id"},
        )
        res = run(h.write_new(target, [{"id": 1, "name": "A"}, {"id": 2, "name": "B"}]))
        assert res.rows_written == 2
        assert h._client.store["user:1"] == {"id": "1", "name": "A"}
        assert h._client.store["user:2"] == {"id": "2", "name": "B"}

    def test_new_existing_fails(self):
        h = Harness(store={"user:99": {"id": "99"}})
        with pytest.raises(ValueError, match="already exists"):
            run(h.write_new(
                WriteTargetSpec(table="user", columns=(("id", "integer"),)),
                [{"id": 1}],
            ))

    def test_replace_copies_to_backup(self):
        h = Harness(store={"user:99": {"id": "99", "name": "old"}})
        res = run(h.write_replace(
            WriteTargetSpec(
                table="user",
                columns=(("id", "integer"), ("name", "string")),
            ),
            [{"id": 1, "name": "new"}],
        ))
        assert res.backup is not None
        bak_prefix = res.backup.identifier.replace(":*", "")
        assert h._client.store[f"{bak_prefix}:99"] == {"id": "99", "name": "old"}
        # Original now has the new row only
        assert "user:99" not in h._client.store
        assert h._client.store["user:1"] == {"id": "1", "name": "new"}

    def test_replace_without_backup(self):
        h = Harness(store={"user:99": {"id": "99"}})
        res = run(h.write_replace(
            WriteTargetSpec(table="user", columns=(("id", "integer"),)),
            [{"id": 1}], backup=False,
        ))
        assert res.backup is None
        assert "user:99" not in h._client.store

    def test_in_place_snapshot_and_rewrite(self):
        h = Harness(store={"user:99": {"id": "99", "name": "old"}})
        res = run(h.write_in_place(
            WriteTargetSpec(
                table="user",
                columns=(("id", "integer"), ("name", "string")),
            ),
            [{"id": 1, "name": "new"}],
        ))
        assert res.backup.extra.get("mode") == "snapshot"
        bak_prefix = res.backup.identifier.replace(":*", "")
        assert h._client.store[f"{bak_prefix}:99"] == {"id": "99", "name": "old"}
        assert h._client.store["user:1"] == {"id": "1", "name": "new"}
        assert "user:99" not in h._client.store

    def test_in_place_missing_fails(self):
        h = Harness()
        with pytest.raises(ValueError, match="existing target"):
            run(h.write_in_place(
                WriteTargetSpec(table="user", columns=(("id", "integer"),)),
                [{"id": 1}],
            ))

    def test_requires_columns(self):
        h = Harness()
        with pytest.raises(ValueError, match="target.columns"):
            run(h.write_new(WriteTargetSpec(table="t"), []))

    def test_connector_inherits_mixin(self):
        from datalic_redis import RedisConnector
        assert issubclass(RedisConnector, RedisWriteMixin)
