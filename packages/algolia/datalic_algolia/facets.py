"""Flatten an Algolia search response's facet blocks into table rows.

A search with ``facets`` answers counts in ``facets`` (attribute -> value ->
count) and numeric ranges in ``facets_stats`` (min / max / avg / sum), not in
``hits``. Callers read only ``rows``, so both become rows:
``{"facet", "value", "count"}`` per value (count descending) and
``{"facet", "min", "max", "avg", "sum"}`` per numeric attribute.
"""

from __future__ import annotations

from typing import Any


def facet_rows(response: dict[str, Any]) -> list[dict[str, Any]]:
    """Rows for ``facets`` and ``facets_stats`` (see module doc)."""
    rows: list[dict[str, Any]] = []
    for attribute, values in (response.get("facets") or {}).items():
        ordered = sorted((values or {}).items(), key=lambda kv: (-int(kv[1] or 0), str(kv[0])))
        for value, count in ordered:
            rows.append({"facet": attribute, "value": value, "count": count})
    for attribute, stats in (response.get("facets_stats") or {}).items():
        stats = stats or {}
        rows.append({"facet": attribute, **{k: stats.get(k) for k in ("min", "max", "avg", "sum")}})
    return rows


def facet_hit_rows(response: dict[str, Any], facet_name: str) -> list[dict[str, Any]]:
    """Rows for a facet-value search: ``{facet, value, count}`` per hit."""
    return [
        {"facet": facet_name, "value": h.get("value"), "count": h.get("count")}
        for h in response.get("facetHits") or []
    ]


def columns_of(rows: list[dict[str, Any]]) -> list[str]:
    """Union of row keys in first-seen order."""
    seen: dict[str, None] = {}
    for row in rows:
        for key in row:
            seen.setdefault(key, None)
    return list(seen)


__all__ = ["columns_of", "facet_hit_rows", "facet_rows"]
