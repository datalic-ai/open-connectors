"""Key counts per key pattern, for the object browser.

Deliberately NOT ``SupportsRowCount``: that protocol promises an exact, cheap
tabular count the paging grid relies on, and a large keyspace's count here is
an estimate. ``estimate_rows`` is what a navigator shows next to an object.

The driver lists a key *prefix* (``user`` for ``user:1``, ``user:2`` …) as one
browsable object, so an object's "rows" are the keys that share its prefix.
One SCAN pass builds the per-prefix histogram for every object (a tree refresh
counts each object in turn, so the pass is memoised briefly). On a keyspace
larger than the scan budget the count is an estimate: the prefix's share of
the keys scanned, scaled to ``DBSIZE``.
"""

from __future__ import annotations

import logging
import time
from typing import Any

logger = logging.getLogger(__name__)

# How many keys one counting pass examines before it extrapolates.
COUNT_SCAN_BUDGET = 200_000
# How long one pass's histogram answers further estimate_rows calls (seconds).
_HISTOGRAM_TTL = 5.0


def key_prefix(key: str) -> str:
    """The object a key belongs to: the part before the first ``:``, or the key."""
    return key.split(":", 1)[0] if ":" in key else key


def _decode(key: Any) -> str:
    if isinstance(key, bytes):
        return key.decode("utf-8", errors="replace")
    return key if isinstance(key, str) else str(key)


class RedisRowCountMixin:
    """``estimate_rows`` over ``self._client`` (redis.asyncio)."""

    _prefix_histogram: tuple[float, dict[str, int], int, int] | None = None

    async def estimate_rows(self, table: str, schema: str | None = None) -> int:
        """Keys under the ``table`` prefix: exact when the whole keyspace fits
        the scan budget, else the scanned share scaled to ``DBSIZE``."""
        counts, examined, total = await self._prefix_counts()
        matched = counts.get(table, 0)
        if examined >= total or examined == 0:
            return matched
        return int(round(matched * total / examined))

    async def _prefix_counts(self) -> tuple[dict[str, int], int, int]:
        cached = self._prefix_histogram
        if cached is not None and time.monotonic() - cached[0] < _HISTOGRAM_TTL:
            return cached[1], cached[2], cached[3]
        total = int(await self._client.dbsize())
        counts: dict[str, int] = {}
        examined = 0
        cursor: Any = 0
        while total:
            cursor, keys = await self._client.scan(cursor=cursor, count=1000)
            for k in keys:
                p = key_prefix(_decode(k))
                counts[p] = counts.get(p, 0) + 1
            examined += len(keys)
            if int(cursor) == 0:
                # A finished pass is exact, whatever DBSIZE said a moment ago.
                total = examined
                break
            if examined >= COUNT_SCAN_BUDGET:
                logger.info("[redis.estimate_rows] keyspace of %d keys exceeds the scan budget; "
                            "counts are estimated from %d keys", total, examined)
                break
        self._prefix_histogram = (time.monotonic(), counts, examined, total)
        return counts, examined, total
