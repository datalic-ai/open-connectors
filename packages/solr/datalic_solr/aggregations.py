"""Flatten Solr facet / stats / grouping responses into table rows.

Counts, group-bys and metrics come back outside ``response.docs``; callers of
:meth:`SolrConnector.execute` read only ``rows``, so an answer left in those
blocks is an empty answer. Shapes handled:

* **JSON Facet API** (``facets``): one row per innermost bucket. A bucket
  facet contributes a key column named after its label (the bucket ``val``)
  and a ``count`` column; nested bucket facets produce one row per leaf
  bucket carrying every ancestor key, with an ancestor's count renamed
  ``<label>.count``; stat functions (``sum(x)``, ``avg(x)``, ``unique(x)``
  ...) become a column named after their label; a query facet (a ``count``
  with no ``buckets``) contributes ``<label>.count`` plus its sub-facets.
  ``missing`` / ``allBuckets`` blocks become rows whose key is ``null`` /
  ``"(all)"``.
* **Classic faceting** (``facet_counts``): ``{"facet", "value", "count"}`` per
  field value, query and range bucket.
* **Stats component** (``stats.stats_fields``): one row per field.
* **Grouping** (``grouped``): one row per document with ``group.<field>``.
"""

from __future__ import annotations

from typing import Any

_META_KEYS = frozenset({"val", "count", "buckets", "numBuckets", "missing", "allBuckets",
                        "before", "after", "between"})


def _is_bucket_facet(value: Any) -> bool:
    return isinstance(value, dict) and isinstance(value.get("buckets"), list)


def _is_query_facet(value: Any) -> bool:
    return isinstance(value, dict) and "count" in value and "buckets" not in value


def _has_bucket_children(node: dict[str, Any]) -> bool:
    return any(
        k not in _META_KEYS and (_is_bucket_facet(v) or _is_query_facet(v))
        for k, v in node.items()
    )


def _level_rows(level: dict[str, Any], prefix: dict[str, Any]) -> list[dict[str, Any]]:
    metrics = {k: v for k, v in level.items()
               if k not in _META_KEYS and not isinstance(v, dict)}
    base = {**prefix, **metrics}
    rows: list[dict[str, Any]] = []
    for name, value in level.items():
        if name in _META_KEYS:
            continue
        if _is_bucket_facet(value):
            buckets = list(value["buckets"])
            if isinstance(value.get("missing"), dict):
                buckets.append({"val": None, **value["missing"]})
            if isinstance(value.get("allBuckets"), dict):
                buckets.append({"val": "(all)", **value["allBuckets"]})
            for bucket in buckets:
                row = {**base, name: bucket.get("val"), "count": bucket.get("count")}
                if _has_bucket_children(bucket):
                    row[f"{name}.count"] = row.pop("count")
                    rows.extend(_level_rows(bucket, row))
                else:
                    row.update({k: v for k, v in bucket.items()
                                if k not in _META_KEYS and not isinstance(v, dict)})
                    rows.append(row)
        elif _is_query_facet(value):
            inner_prefix = {**base, f"{name}.count": value.get("count")}
            sub = _level_rows(value, inner_prefix)
            rows.extend(sub)
    if not rows and (base or "count" in level):
        row = dict(base)
        if not prefix and "count" in level:
            row = {"count": level["count"], **row}
        rows.append(row)
    return rows


def json_facet_rows(facets: dict[str, Any] | None) -> list[dict[str, Any]]:
    """Rows for a JSON Facet API ``facets`` block (see module doc)."""
    if not facets:
        return []
    return _level_rows(facets, {})


def classic_facet_rows(facet_counts: dict[str, Any] | None) -> list[dict[str, Any]]:
    """Rows for classic ``facet_counts`` (fields, queries, ranges)."""
    if not facet_counts:
        return []
    rows: list[dict[str, Any]] = []
    for field, flat in (facet_counts.get("facet_fields") or {}).items():
        pairs = flat.items() if isinstance(flat, dict) else zip(flat[0::2], flat[1::2])
        for value, count in pairs:
            rows.append({"facet": field, "value": value, "count": count})
    for query, count in (facet_counts.get("facet_queries") or {}).items():
        rows.append({"facet": "query", "value": query, "count": count})
    for field, block in (facet_counts.get("facet_ranges") or {}).items():
        flat = block.get("counts") or []
        pairs = flat.items() if isinstance(flat, dict) else zip(flat[0::2], flat[1::2])
        for value, count in pairs:
            rows.append({"facet": field, "value": value, "count": count})
    return rows


def stats_rows(stats: dict[str, Any] | None) -> list[dict[str, Any]]:
    """Rows for the stats component: one per field."""
    if not stats:
        return []
    rows = []
    for field, block in (stats.get("stats_fields") or {}).items():
        block = block or {}
        rows.append({"field": field, **{k: v for k, v in block.items()
                                        if not isinstance(v, (dict, list))}})
    return rows


def group_rows(grouped: dict[str, Any] | None) -> list[dict[str, Any]]:
    """Rows for grouping: one per document with ``group.<field>`` and the group's size."""
    if not grouped:
        return []
    rows = []
    for field, block in grouped.items():
        for group in block.get("groups") or []:
            doclist = group.get("doclist") or {}
            for doc in doclist.get("docs") or []:
                rows.append({f"group.{field}": group.get("groupValue"),
                             "group_found": doclist.get("numFound"), **doc})
    return rows


def columns_of(rows: list[dict[str, Any]]) -> list[str]:
    """Union of row keys in first-seen order."""
    seen: dict[str, None] = {}
    for row in rows:
        for key in row:
            seen.setdefault(key, None)
    return list(seen)


__all__ = ["classic_facet_rows", "columns_of", "group_rows", "json_facet_rows", "stats_rows"]
