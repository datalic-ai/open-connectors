"""Pins Redis's per-key-pattern counts (``estimate_rows``).

The data tree lists a key prefix as one object and showed 0 rows for every
Redis object because the driver had no count. ``estimate_rows`` returns the
keys under the prefix — exact when one SCAN pass covers the keyspace, scaled
to DBSIZE when the keyspace exceeds the scan budget.
"""

import asyncio
from unittest.mock import AsyncMock

from datalic_db_core import SupportsRowCount
from datalic_redis import RedisConnector
from datalic_redis import counts as counts_mod


def _conn(pages: list[tuple[int, list]], dbsize: int) -> RedisConnector:
    conn = RedisConnector({"host": "localhost"})
    client = AsyncMock()
    client.dbsize = AsyncMock(return_value=dbsize)
    client.scan = AsyncMock(side_effect=list(pages))
    conn._client = client
    return conn


def test_estimate_is_not_the_exact_row_count_protocol():
    """The paging grid trusts SupportsRowCount to be exact; this count may be scaled."""
    assert not isinstance(RedisConnector({"host": "localhost"}), SupportsRowCount)


def test_counts_keys_per_prefix_exactly_in_one_pass():
    conn = _conn([(7, ["user:1", "user:2", b"order:1"]), (0, ["user:3", "config"])], dbsize=5)
    assert asyncio.run(conn.estimate_rows("user")) == 3
    assert asyncio.run(conn.estimate_rows("order")) == 1
    assert asyncio.run(conn.estimate_rows("config")) == 1
    assert asyncio.run(conn.estimate_rows("missing")) == 0
    # One SCAN pass answered every object (memoised), not one pass per object.
    assert conn._client.scan.await_count == 2


def test_empty_keyspace_is_zero_without_scanning():
    conn = _conn([], dbsize=0)
    assert asyncio.run(conn.estimate_rows("user")) == 0
    conn._client.scan.assert_not_awaited()


def test_large_keyspace_is_scaled_to_dbsize(monkeypatch):
    monkeypatch.setattr(counts_mod, "COUNT_SCAN_BUDGET", 4)
    conn = _conn([(9, ["a:1", "a:2", "b:1", "b:2"]), (0, ["never read"])], dbsize=100)
    assert asyncio.run(conn.estimate_rows("a")) == 50
