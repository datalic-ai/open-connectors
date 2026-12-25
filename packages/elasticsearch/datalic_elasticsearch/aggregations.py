"""Flatten an Elasticsearch ``aggregations`` response into table rows.

A search with ``aggs`` answers counts, group-bys and metrics in the
response's ``aggregations`` object, not in ``hits``. Callers of
:meth:`ElasticsearchConnector.execute` only read ``columns`` / ``rows``,
so an aggregation that is not turned into rows is an empty answer — the
symptom this module exists to prevent (a ``size: 0`` + ``terms`` request
came back with zero rows).

Shape of the output (one row per innermost bucket):

* a bucket aggregation (``terms``, ``date_histogram``, ``histogram``,
  ``range``, ``filters``, ``composite``, ...) contributes a key column
  named after the aggregation (``key_as_string`` preferred, so dates read
  as dates) and a ``doc_count`` column; a composite key expands to
  ``<agg>.<source>`` columns;
* nested bucket aggregations produce one row per leaf bucket, carrying
  every ancestor's key, with an ancestor's count renamed
  ``<agg>.doc_count`` so it does not collide with the leaf's;
* single-value metrics (``avg``, ``sum``, ``min``, ``max``,
  ``cardinality``, ``value_count``, ...) become a column named after the
  aggregation; multi-value metrics (``stats``, ``extended_stats``,
  ``percentiles``) become ``<agg>.<field>`` columns;
* a single-bucket aggregation (``filter``, ``global``, ``missing``,
  ``nested``) contributes ``<agg>.doc_count`` and its sub-aggregations;
* sibling bucket aggregations at one level each yield their own rows.
"""

from __future__ import annotations

from typing import Any

# Keys of a bucket / aggregation object that are bookkeeping, not a
# sub-aggregation.
_BUCKET_META_KEYS = frozenset({
    "key", "key_as_string", "doc_count", "doc_count_error_upper_bound",
    "sum_other_doc_count", "meta", "from", "from_as_string", "to",
    "to_as_string", "bg_count", "score", "after_key", "interval",
})


def _is_bucket_agg(value: dict[str, Any]) -> bool:
    return "buckets" in value


def _is_single_bucket_agg(value: dict[str, Any]) -> bool:
    # filter / global / missing / nested / reverse_nested / sampler.
    return "doc_count" in value and "buckets" not in value and "value" not in value


def _metric_columns(name: str, value: dict[str, Any]) -> dict[str, Any]:
    """Columns for one metric aggregation result."""
    if "value" in value:
        return {name: value["value"]}
    if isinstance(value.get("values"), dict):  # percentiles / percentile_ranks
        return {f"{name}.{k}": v for k, v in value["values"].items()}
    if isinstance(value.get("hits"), dict):  # top_hits
        return {name: [h.get("_source", {}) for h in value["hits"].get("hits", [])]}
    out: dict[str, Any] = {}
    for k, v in value.items():
        if k in ("meta", "value_as_string") or k.endswith("_as_string"):
            continue
        if isinstance(v, dict):  # extended_stats std_deviation_bounds
            for sk, sv in v.items():
                if not isinstance(sv, (dict, list)):
                    out[f"{name}.{k}.{sk}"] = sv
        elif not isinstance(v, list):
            out[f"{name}.{k}"] = v
    return out


def _bucket_key(name: str, bucket: dict[str, Any], bucket_id: str | None) -> dict[str, Any]:
    if "key_as_string" in bucket:
        return {name: bucket["key_as_string"]}
    key = bucket.get("key", bucket_id)
    if isinstance(key, dict):  # composite
        return {f"{name}.{k}": v for k, v in key.items()}
    return {name: key}


def _level_rows(level: dict[str, Any], prefix: dict[str, Any]) -> list[dict[str, Any]]:
    """Rows for one aggregation level (the response root or one bucket)."""
    metrics: dict[str, Any] = {}
    bucket_aggs: list[tuple[str, dict[str, Any]]] = []
    single_aggs: list[tuple[str, dict[str, Any]]] = []
    for name, value in level.items():
        if name in _BUCKET_META_KEYS or not isinstance(value, dict):
            continue
        if _is_bucket_agg(value):
            bucket_aggs.append((name, value))
        elif _is_single_bucket_agg(value):
            single_aggs.append((name, value))
        else:
            metrics.update(_metric_columns(name, value))

    base = {**prefix, **metrics}
    rows: list[dict[str, Any]] = []
    for name, value in single_aggs:
        inner_prefix = {**base, f"{name}.doc_count": value.get("doc_count")}
        rows.extend(_level_rows(value, inner_prefix))
    for name, value in bucket_aggs:
        buckets = value["buckets"]
        items = (
            list(buckets.items()) if isinstance(buckets, dict)  # keyed filters / ranges
            else [(None, b) for b in buckets]
        )
        for bucket_id, bucket in items:
            row = {**base, **_bucket_key(name, bucket, bucket_id),
                   "doc_count": bucket.get("doc_count")}
            if _has_bucket_sub_aggs(bucket):
                # The leaf's own doc_count wins the bare name; this
                # level's count keeps its aggregation's name.
                row[f"{name}.doc_count"] = row.pop("doc_count")
                rows.extend(_level_rows(bucket, row))
            else:
                # Only metrics below: they are columns of this bucket's row.
                for sub_name, sub in bucket.items():
                    if sub_name not in _BUCKET_META_KEYS and isinstance(sub, dict):
                        row.update(_metric_columns(sub_name, sub))
                rows.append(row)
    if not rows and base:
        # No bucket below this level (or every bucket list was empty):
        # the level itself is one row — its metrics plus the ancestors' keys.
        rows.append(base)
    return rows


def _has_bucket_sub_aggs(bucket: dict[str, Any]) -> bool:
    """True when a bucket nests a bucket / single-bucket aggregation."""
    return any(
        k not in _BUCKET_META_KEYS and isinstance(v, dict)
        and (_is_bucket_agg(v) or _is_single_bucket_agg(v))
        for k, v in bucket.items()
    )


def aggregation_rows(aggregations: dict[str, Any] | None) -> list[dict[str, Any]]:
    """Flatten a search response's ``aggregations`` into rows (see module doc)."""
    if not aggregations:
        return []
    return _level_rows(aggregations, {})


def aggregations_truncated(aggregations: dict[str, Any] | None) -> bool:
    """True when any bucket aggregation left documents out of its buckets.

    A ``terms`` aggregation returns its top ``size`` buckets and reports
    the rest in ``sum_other_doc_count``; a composite returns an
    ``after_key`` when more pages exist.
    """
    if not aggregations:
        return False
    return _other_docs(aggregations)


def _other_docs(node: Any) -> bool:
    if isinstance(node, dict):
        if node.get("after_key") or (node.get("sum_other_doc_count") or 0) > 0:
            return True
        return any(_other_docs(v) for v in node.values())
    if isinstance(node, list):
        return any(_other_docs(v) for v in node)
    return False


def columns_of(rows: list[dict[str, Any]]) -> list[str]:
    """Union of row keys in first-seen order."""
    seen: dict[str, None] = {}
    for row in rows:
        for k in row:
            seen.setdefault(k, None)
    return list(seen)


__all__ = ["aggregation_rows", "aggregations_truncated", "columns_of"]
