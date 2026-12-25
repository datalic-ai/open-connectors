"""In-database data preparation for Redis.

Redis is a KV store — no tabular UPDATE semantics. PrepMixin returns
supports_prep=False; uses DuckDB fallback path.
"""

from __future__ import annotations

try:
    from datalic_db_core.prep import PrepMixin
except ImportError:
    class PrepMixin:
        pass


class RedisPrepMixin(PrepMixin):
    def supports_prep(self):
        return False  # Redis KV — no tabular prep

    def supported_prep_ops(self):
        return set()


__all__ = ["RedisPrepMixin"]
