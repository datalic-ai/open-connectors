"""Pure helpers: decode stored cell bytes and profile one column of sampled rows.

A key-value / wide-column store has no server-side aggregate for a column, so
``analyze_column`` reads a bounded sample and profiles it here. Nothing in this
module does I/O.
"""
from __future__ import annotations

import logging
import math
from collections import Counter
from typing import Any

logger = logging.getLogger(__name__)


def decode_bytes(raw: bytes | bytearray | memoryview | str | None) -> Any:
    """A readable value for stored bytes.

    UTF-8 text stays text; an 8-byte value that is not printable text is read
    as a big-endian signed 64-bit integer (the encoding counters use); anything
    else becomes ``0x``-prefixed hex so it survives JSON.
    """
    if raw is None or isinstance(raw, str):
        return raw
    data = bytes(raw)
    try:
        text = data.decode("utf-8")
        if text.isprintable() or text == "":
            return text
    except UnicodeDecodeError:
        pass
    if len(data) == 8:
        return int.from_bytes(data, "big", signed=True)
    return "0x" + data.hex()


def as_number(value: Any) -> float | None:
    """``value`` as a float when it is (or spells) a finite number, else None."""
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, (int, float)):
        f = float(value)
    elif isinstance(value, str):
        try:
            f = float(value.strip())
        except ValueError:
            return None
    else:
        return None
    return f if math.isfinite(f) else None


def _hashable(value: Any) -> Any:
    if isinstance(value, (list, tuple)):
        return tuple(_hashable(v) for v in value)
    if isinstance(value, dict):
        return tuple(sorted((str(k), _hashable(v)) for k, v in value.items()))
    return value


def profile_values(values: list[Any], top_n: int = 10, *, sampled: bool, schema_type: str | None = None) -> dict[str, Any]:
    """The analyze_column envelope for ``values`` (one entry per row; None = missing).

    Keys match the SQL / InfluxDB implementations: row/null/distinct counts,
    top values, min/max, and mean/stddev when every present value is numeric.
    """
    if top_n < 1 or top_n > 100:
        raise ValueError(f"top_n must be in [1, 100]; got {top_n}")
    row_count = len(values)
    present = [v for v in values if v is not None]
    counts = Counter(_hashable(v) for v in present)
    env: dict[str, Any] = {
        "row_count": row_count,
        "non_null_count": len(present),
        "null_count": row_count - len(present),
        "null_rate": (row_count - len(present)) / row_count if row_count else 0.0,
        "distinct_count": len(counts),
        "cardinality_ratio": len(counts) / row_count if row_count else 0.0,
        "min": None, "max": None, "mean": None, "stddev": None,
        "top_values": None,
        "top_values_skipped_reason": None,
        "inferred_type": "unknown",
        "schema_type": schema_type,
        "sampled": sampled,
    }
    if not present:
        env["top_values_skipped_reason"] = "no values in the sample"
        return env
    env["top_values"] = [{"value": v if not isinstance(v, tuple) else list(v), "count": n} for v, n in counts.most_common(top_n)]
    nums = [as_number(v) for v in present]
    if all(n is not None for n in nums):
        fl = [n for n in nums if n is not None]
        env["inferred_type"] = "numeric"
        env["min"], env["max"] = min(fl), max(fl)
        mean = sum(fl) / len(fl)
        env["mean"] = mean
        if len(fl) > 1:
            env["stddev"] = math.sqrt(sum((x - mean) ** 2 for x in fl) / (len(fl) - 1))
        return env
    if all(isinstance(v, bool) for v in present):
        env["inferred_type"] = "boolean"
        return env
    if all(isinstance(v, str) for v in present):
        env["inferred_type"] = "string"
        env["min"], env["max"] = min(present), max(present)
        return env
    env["inferred_type"] = "mixed"
    return env


__all__ = ["as_number", "decode_bytes", "profile_values"]
