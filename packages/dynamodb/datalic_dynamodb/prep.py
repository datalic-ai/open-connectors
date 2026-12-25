"""In-database data preparation for DynamoDB.

DynamoDB has no UPDATE equivalent — uses batch scan+put for transforms.
PrepMixin maps onto: create backup table + scan+transform+put + swap.
"""

from __future__ import annotations

from datetime import datetime, timezone

try:
    from datalic_db_core.prep import (
        PrepCommitResult, PrepDiffResult, PrepExecResult, PrepMixin,
    )
except ImportError:
    class PrepMixin:
        pass


def _ts_suffix():
    return datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")


class DynamoDbPrepMixin(PrepMixin):
    """DynamoDB doesn't support in-place UPDATE, so prep is limited.
    For now, returns supports_prep=False — uses DuckDB fallback."""

    def supports_prep(self):
        return False  # DynamoDB lacks UPDATE; DuckDB path is better

    def supported_prep_ops(self):
        return set()


__all__ = ["DynamoDbPrepMixin"]
