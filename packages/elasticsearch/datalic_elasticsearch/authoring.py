"""Query-writing guidance for Elasticsearch, shown to the model that authors a query.

The engine's author prompt is dialect-agnostic; it asks db-core
(:func:`datalic_db_core.authoring_guidance`) for a per-dialect note, and
db-core asks the registered connector for this text. It lives here
because the request shape belongs to this connector's ``execute()``.

Symptom it prevents: with no note, models wrote REST-console syntax
(``GET /<index>/_search`` followed by a body) or SQL, which
``execute()`` cannot parse — it accepts one JSON object only.

The text describes structure only (placeholders, no business vocabulary).
"""

from __future__ import annotations

AUTHORING_GUIDANCE = (
    "Write the query as ONE JSON object: the search request body plus an "
    '"index" key naming the target index — no HTTP verb, no URL path, no '
    "SQL. Shape: "
    '{"index": "<index>", "query": {...}, "size": <n>, "sort": [...], '
    '"aggs": {...}}. "index" is required; wildcard "*" / "_all" and '
    "system indices are refused (list several indices comma-separated). "
    'For counts, group-bys and metrics set "size": 0 and use "aggs" '
    "(terms, date_histogram, histogram, range, filters, composite; avg, sum, "
    "min, max, cardinality, value_count, stats, percentiles) — each bucket "
    "comes back as one row with the aggregation name as the key column, "
    "doc_count, and one column per metric. Aggregate on keyword / numeric / "
    "date fields (a text field's .keyword sub-field, not the text field).\n"
    "Example: "
    '{"index": "<index>", "size": 0, '
    '"query": {"range": {"<date_field>": {"gte": "<start>"}}}, '
    '"aggs": {"by_<dimension>": {"terms": {"field": "<keyword_field>", '
    '"size": 20}, "aggs": {"total": {"sum": {"field": "<numeric_field>"}}}}}}'
)

__all__ = ["AUTHORING_GUIDANCE"]
