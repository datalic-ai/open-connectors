"""Pure helpers that build the ``analyze_column`` envelope.

The envelope keys match every other driver's ``analyze_column`` so the
agent reads one shape regardless of dialect.
"""
from __future__ import annotations

import logging
from typing import Any

logger = logging.getLogger(__name__)


def new_envelope(row_count: int, schema_type: str | None = None) -> dict[str, Any]:
    """An envelope with every key present and nothing measured yet."""
    return {
        "row_count": row_count,
        "non_null_count": 0,
        "null_count": 0,
        "null_rate": 0.0,
        "distinct_count": 0,
        "cardinality_ratio": 0.0,
        "min": None, "max": None, "mean": None, "stddev": None,
        "top_values": None,
        "top_values_skipped_reason": None,
        "inferred_type": "unknown",
        "schema_type": schema_type,
        "sampled": False,
    }


def apply_counts(envelope: dict[str, Any], pairs: list[tuple[Any, int]], top_n: int) -> dict[str, Any]:
    """Fill distinct / null / top-N figures from ``(value, count)`` pairs.

    A ``None`` or empty-string value counts as null (a series without the label).
    """
    row_count = int(envelope["row_count"] or 0)
    present = [(v, int(c)) for v, c in pairs if v not in (None, "")]
    present.sort(key=lambda p: (-p[1], str(p[0])))
    non_null = sum(c for _, c in present)
    envelope["non_null_count"] = non_null
    envelope["null_count"] = max(row_count - non_null, 0)
    envelope["null_rate"] = envelope["null_count"] / row_count if row_count else 0.0
    envelope["distinct_count"] = len(present)
    envelope["cardinality_ratio"] = len(present) / row_count if row_count else 0.0
    if present:
        values = [v for v, _ in present]
        try:
            envelope["min"], envelope["max"] = min(values), max(values)
        except TypeError as e:  # mixed value types cannot be ordered; leave min/max empty
            logger.warning("[analyze_column] cannot order values for min/max: %s", e, exc_info=True)
        envelope["top_values"] = [{"value": v, "count": c} for v, c in present[:top_n]]
    else:
        envelope["top_values"] = []
        envelope["top_values_skipped_reason"] = "no values"
    return envelope


__all__ = ["apply_counts", "new_envelope"]
