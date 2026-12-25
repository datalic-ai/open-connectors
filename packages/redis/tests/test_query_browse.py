"""Pins Redis's intentional non-support of tabular row read and row count.

Redis is a key-value store, not a tabular database. There is no faithful
whole-keyspace "row read": keys span heterogeneous data structures (strings,
hashes, lists, sets, sorted sets, streams), so there is no single row shape to
return, no stable arbitrary-attribute sort order, and no exact, cheap row count
(DBSIZE counts keys, not rows, and SCAN-based enumeration is non-atomic).

Because of that, the RedisConnector deliberately does NOT implement the
SupportsRowRead (read_rows) or SupportsRowCount (count_rows) protocols. The
engine's grid/browse endpoints already degrade gracefully when a connector
lacks these protocols — they return 501 for a paged row read and omit the
total-count field — so no Redis-specific code is needed to honor them.

This test exists to keep that decision honest: if someone later adds either
protocol to RedisConnector without a faithful implementation, these assertions
fail and force the conversation.
"""

from datalic_db_core import (
    FeatureCapability,
    SupportsRowRead,
    SupportsRowCount,
)
from datalic_redis import RedisConnector, CAPABILITIES


class TestIntentionalGridNonSupport:
    def test_does_not_support_row_read(self):
        """Redis has no faithful whole-keyspace tabular row read."""
        conn = RedisConnector({"host": "localhost"})
        assert not isinstance(conn, SupportsRowRead)

    def test_does_not_support_row_count(self):
        """Redis has no exact, cheap tabular row count (DBSIZE counts keys)."""
        conn = RedisConnector({"host": "localhost"})
        assert not isinstance(conn, SupportsRowCount)


class TestCapabilitiesExported:
    def test_capabilities_is_feature_capability(self):
        assert isinstance(CAPABILITIES, FeatureCapability)
