"""In-database data preparation for InfluxDB.

InfluxDB doesn't support UPDATE on existing points — data is immutable
once written. PrepMixin returns supports_prep=False; uses DuckDB fallback.
"""

from __future__ import annotations

try:
    from datalic_db_core.prep import PrepMixin
except ImportError:
    class PrepMixin:
        pass


class InfluxDbPrepMixin(PrepMixin):
    def supports_prep(self):
        return False  # InfluxDB points are immutable

    def supported_prep_ops(self):
        return set()


__all__ = ["InfluxDbPrepMixin"]
