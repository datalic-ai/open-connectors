"""Flatten a Meilisearch search response's facet blocks into table rows.

A search with ``facets`` answers counts and group-bys in
``facetDistribution`` (value -> document count per facet attribute) and
numeric ranges in ``facetStats`` (min / max per numeric facet), not in
``hits``. Callers of :meth:`MeilisearchConnector.execute` read only
``columns`` / ``rows``, so a facet answer that is not turned into rows is an
empty answer.

Output rows:

* one row per (attribute, value) of ``facetDistribution``:
  ``{"facet": <attribute>, "value": <value>, "count": <documents>}``,
  ordered by count descending then value, per attribute;
* one row per numeric attribute of ``facetStats``:
  ``{"facet": <attribute>, "min": <min>, "max": <max>}``.
"""

from __future__ import annotations

from typing import Any


def facet_rows(response: dict[str, Any]) -> list[dict[str, Any]]:
    """Rows for ``facetDistribution`` and ``facetStats`` (see module doc)."""
    rows: list[dict[str, Any]] = []
    distribution = response.get("facetDistribution") or {}
    for attribute in distribution:
        values = distribution[attribute] or {}
        ordered = sorted(values.items(), key=lambda kv: (-int(kv[1] or 0), str(kv[0])))
        for value, count in ordered:
            rows.append({"facet": attribute, "value": value, "count": count})
    stats = response.get("facetStats") or {}
    for attribute in stats:
        block = stats[attribute] or {}
        rows.append({"facet": attribute, "min": block.get("min"), "max": block.get("max")})
    return rows


def facet_search_rows(response: dict[str, Any], facet_name: str) -> list[dict[str, Any]]:
    """Rows for a ``facet-search`` response: ``{facet, value, count}`` per hit."""
    return [
        {"facet": facet_name, "value": hit.get("value"), "count": hit.get("count")}
        for hit in response.get("facetHits") or []
    ]


def columns_of(rows: list[dict[str, Any]]) -> list[str]:
    """Union of row keys in first-seen order."""
    seen: dict[str, None] = {}
    for row in rows:
        for key in row:
            seen.setdefault(key, None)
    return list(seen)


__all__ = ["columns_of", "facet_rows", "facet_search_rows"]
