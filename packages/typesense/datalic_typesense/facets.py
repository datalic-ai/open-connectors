"""Flatten a Typesense search result's facets and groups into table rows.

A search with ``facet_by`` answers counts in ``facet_counts`` (and numeric
min / max / avg / sum in each facet's ``stats``); a search with ``group_by``
returns ``grouped_hits`` instead of ``hits``. Callers read only ``rows``, so
both are turned into rows here:

* one ``{"facet", "value", "count"}`` row per facet value, then one
  ``{"facet", "min", "max", "avg", "sum", "total_values"}`` row per facet that
  carries stats;
* one row per hit inside a group, with the group's key values as
  ``group.<field>`` columns and the group's size as ``group_found``.
"""

from __future__ import annotations

from typing import Any

_STAT_KEYS = ("min", "max", "avg", "sum", "total_values")


def facet_rows(result: dict[str, Any]) -> list[dict[str, Any]]:
    """Rows for ``facet_counts`` (see module doc)."""
    rows: list[dict[str, Any]] = []
    stats_rows: list[dict[str, Any]] = []
    for facet in result.get("facet_counts") or []:
        name = facet.get("field_name")
        for c in facet.get("counts") or []:
            rows.append({"facet": name, "value": c.get("value"), "count": c.get("count")})
        stats = facet.get("stats") or {}
        if any(k in stats for k in ("min", "max", "avg", "sum")):
            stats_rows.append({"facet": name, **{k: stats.get(k) for k in _STAT_KEYS}})
    return rows + stats_rows


def group_rows(
    result: dict[str, Any], group_by: str, hit_row: Any,
) -> list[dict[str, Any]]:
    """Rows for ``grouped_hits``; ``hit_row`` turns one hit into a row."""
    fields = [f.strip() for f in str(group_by or "").split(",") if f.strip()]
    rows: list[dict[str, Any]] = []
    for group in result.get("grouped_hits") or []:
        keys = group.get("group_key") or []
        prefix = {f"group.{f}": (keys[i] if i < len(keys) else None) for i, f in enumerate(fields)}
        prefix["group_found"] = group.get("found")
        for hit in group.get("hits") or []:
            rows.append({**prefix, **hit_row(hit)})
    return rows


def columns_of(rows: list[dict[str, Any]]) -> list[str]:
    """Union of row keys in first-seen order."""
    seen: dict[str, None] = {}
    for row in rows:
        for key in row:
            seen.setdefault(key, None)
    return list(seen)


__all__ = ["columns_of", "facet_rows", "group_rows"]
