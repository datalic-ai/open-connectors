"""Turn a turbopuffer query response into table rows.

A query with ``aggregate_by`` answers in ``aggregations`` (one value per
label) or — with ``group_by`` — in ``aggregation_groups`` (one object per
group: the group-by attributes plus each label). Callers read only ``rows``,
so: grouped aggregates become one row per group; ungrouped aggregates become
one row; document rows carry ``id`` and attributes, with ``$dist`` renamed
``_score``.
"""

from __future__ import annotations

from typing import Any


def aggregate_rows(response: dict[str, Any]) -> list[dict[str, Any]]:
    """Rows for ``aggregation_groups`` (one per group) or ``aggregations`` (one row)."""
    groups = response.get("aggregation_groups")
    if groups:
        return [dict(g) for g in groups]
    aggs = response.get("aggregations")
    if aggs:
        return [dict(aggs)]
    return []


def document_rows(response: dict[str, Any], *, score_kind: str | None,
                  drop: tuple[str, ...] = ("vector",)) -> list[dict[str, Any]]:
    """Rows for ``rows``: ``$dist`` becomes ``_score`` (labeled when ``score_kind``)."""
    out = []
    for r in response.get("rows") or []:
        row = {k: v for k, v in r.items() if k not in drop and k != "$dist"}
        if "$dist" in r:
            row["_score"] = r["$dist"]
            if score_kind:
                row["score_kind"] = score_kind
        out.append(row)
    return out


def columns_of(rows: list[dict[str, Any]]) -> list[str]:
    """Union of row keys in first-seen order."""
    seen: dict[str, None] = {}
    for row in rows:
        for key in row:
            seen.setdefault(key, None)
    return list(seen)


__all__ = ["aggregate_rows", "columns_of", "document_rows"]
