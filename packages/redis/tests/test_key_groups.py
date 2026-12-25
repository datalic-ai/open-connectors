"""A listed Redis prefix is described by its keys, and reads come back usable.

Symptom that motivated these tests: describing a prefix (``flags``) returned a
single empty ``key`` column, so the discovered profile named prefixes and no
key. The query author could not pick the key a question needs and answered
with ``SCAN`` (a list of key names), shown as verified and wrong: the Redis
engine evals scored 0/8. A prefix's keys are now its columns, typed by their
Redis type; a family of like keys collapses to examples + a counted pattern.

Also pinned here: a string key holding a JSON object comes back as one row of
its fields (a figure inside it was buried in one text cell), and the reverse
sorted-set reads (``ZREVRANGE`` …) are allowed reads with score pairs.
"""

from __future__ import annotations

import asyncio
from unittest.mock import AsyncMock, MagicMock

import pytest

from datalic_redis import DragonflyConnector, KeyDBConnector, RedisConnector, ValkeyConnector
from datalic_redis.connector import SAFE_COMMANDS, _normalize_redis_result
from datalic_redis.key_groups import (
    FAMILY_EXAMPLES, MAX_FAMILY_KEYS, group_key_types, key_columns, type_label,
)

ALL = pytest.mark.parametrize(
    "cls", [RedisConnector, ValkeyConnector, DragonflyConnector, KeyDBConnector]
)

KEYSPACE = {
    "flags:enabled": "set",
    "flags:beta_testers": "set",
    "flags:rollout:checkout_v2": "hash",
    **{f"cart:{4400 + i}": "hash" for i in range(12)},
}


def _run(coro):
    return asyncio.new_event_loop().run_until_complete(coro)


def _client(keyspace: dict[str, str]) -> AsyncMock:
    """A client whose SCAN matches ``prefix:*`` and whose TYPE reads ``keyspace``."""
    client = AsyncMock()

    async def scan(cursor=0, match=None, count=None, **_):
        prefix = (match or "*").rstrip("*")
        return 0, [k for k in keyspace if k.startswith(prefix)]

    async def type_of(key):
        return keyspace.get(key, "none")

    client.scan = AsyncMock(side_effect=scan)
    client.type = AsyncMock(side_effect=type_of)
    client.exists = AsyncMock(side_effect=lambda k: int(k in keyspace))
    client.ttl = AsyncMock(return_value=-1)

    def pipeline(transaction=False):
        pipe = MagicMock()
        queued: list[str] = []
        pipe.type = MagicMock(side_effect=lambda k: queued.append(k))

        async def execute():
            return [keyspace.get(k, "none") for k in queued]

        pipe.execute = execute
        return pipe

    client.pipeline = MagicMock(side_effect=pipeline)
    return client


def _conn(cls, keyspace=KEYSPACE):
    conn = cls({"host": "localhost"})
    conn._client = _client(keyspace)
    return conn


def test_type_label_uses_plain_names_for_module_types():
    assert type_label("hash") == "hash"
    assert type_label(b"zset") == "zset"
    assert type_label("ReJSON-RL") == "json"
    assert type_label("TSDB-TYPE") == "timeseries"


def test_small_families_list_every_key_with_its_type():
    cols = key_columns({"flags:enabled": "set", "flags:rollout:checkout_v2": "hash"})
    assert cols == [("flags:enabled", "set", "set"),
                    ("flags:rollout:checkout_v2", "hash", "hash")]


def test_a_large_family_collapses_to_examples_and_a_counted_pattern():
    n = MAX_FAMILY_KEYS + 7
    cols = key_columns({f"cart:{i:03d}": "hash" for i in range(n)})
    assert [c[0] for c in cols[:FAMILY_EXAMPLES]] == [f"cart:{i:03d}" for i in range(FAMILY_EXAMPLES)]
    assert cols[-1] == ("cart:*", f"hash, {n} keys", "key_pattern")
    assert len(cols) == FAMILY_EXAMPLES + 1


def test_a_mixed_type_family_names_every_type():
    groups = {f"x:{i}": ("hash" if i % 2 else "string") for i in range(MAX_FAMILY_KEYS + 1)}
    assert key_columns(groups)[-1][1] == f"hash/string, {MAX_FAMILY_KEYS + 1} keys"


def test_group_key_types_scans_the_prefix_and_types_keys_in_one_pipeline():
    client = _client(KEYSPACE)
    groups = _run(group_key_types(client, "flags"))
    assert groups == {"flags:beta_testers": "set", "flags:enabled": "set",
                      "flags:rollout:checkout_v2": "hash"}
    assert client.scan.await_args.kwargs["match"] == "flags:*"
    client.pipeline.assert_called_once()
    client.type.assert_not_awaited()


@ALL
def test_describing_a_prefix_lists_its_keys_as_typed_columns(cls):
    schema = _run(_conn(cls).describe_table("flags"))
    assert schema.table_type == "KEY_PREFIX"
    assert [(c.name, c.data_type) for c in schema.columns] == [
        ("flags:beta_testers", "set"), ("flags:enabled", "set"),
        ("flags:rollout:checkout_v2", "hash"),
    ]


@ALL
def test_describing_a_large_prefix_stays_small(cls):
    names = [c.name for c in _run(_conn(cls).describe_table("cart")).columns]
    assert names == ["cart:4400", "cart:4401", "cart:4402", "cart:*"]


@ALL
def test_describing_an_empty_prefix_keeps_the_key_column(cls):
    schema = _run(_conn(cls, {}).describe_table("nothing"))
    assert [c.name for c in schema.columns] == ["key"]


@ALL
def test_analyze_a_key_column_reports_the_item_count(cls):
    conn = _conn(cls)
    conn._client.execute_command = AsyncMock(return_value=5)
    stats = _run(conn.analyze_column("flags", "flags:beta_testers"))
    conn._client.execute_command.assert_awaited_once_with("SCARD", "flags:beta_testers")
    assert stats["row_count"] == 5
    assert stats["schema_type"] == "set"


@ALL
def test_analyze_a_pattern_column_does_not_scan(cls):
    conn = _conn(cls)
    stats = _run(conn.analyze_column("cart", "cart:*"))
    assert stats["schema_type"] == "key_pattern"
    conn._client.scan.assert_not_awaited()


def test_get_of_a_json_object_returns_its_fields_as_one_row():
    text = '{"limit": 75, "names": ["a", "b"], "on": true}'
    assert _normalize_redis_result("GET", text, ["GET", "cfg"]) == [
        {"limit": 75, "names": '["a","b"]', "on": True},
    ]


def test_get_of_plain_text_is_unchanged():
    for text in ("hello", "{not json", "[1, 2]", "{}"):
        assert _normalize_redis_result("GET", text, ["GET", "k"]) == [{"result": text}]


def test_reverse_sorted_set_reads_are_allowed_and_paired():
    for cmd in ("ZREVRANGE", "ZREVRANGEBYSCORE", "ZREVRANK"):
        assert cmd in SAFE_COMMANDS
    rows = _normalize_redis_result(
        "ZREVRANGE", ["ada", "8575"], ["ZREVRANGE", "lb", "0", "0", "WITHSCORES"])
    assert rows == [{"member": "ada", "score": 8575.0}]
