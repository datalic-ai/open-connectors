"""Query-writing guidance for VictoriaMetrics, shown to the model that authors a query.

The engine's author prompt is dialect-agnostic; it asks db-core
(:func:`datalic_db_core.authoring_guidance`) for a per-dialect note, and
db-core asks the registered connector for this text. It lives here because
the request shape belongs to this connector's ``execute()``.

The text describes structure only (placeholders, no business vocabulary).
"""

from __future__ import annotations

AUTHORING_GUIDANCE = (
    "Write ONE MetricsQL expression (PromQL plus VictoriaMetrics extensions "
    "such as WITH (<name> = <expr>) <expr> templates, range_median, "
    "histogram_quantiles, keep_metric_names). Two request shapes are accepted:\n"
    "- Instant query: the expression as a plain string, or "
    '{"query": "<metricsql>", "time": "<unix seconds or RFC 3339>"}. '
    "Returns one row per series at that moment.\n"
    '- Range query: {"query": "<metricsql>", "start": "<time>", "end": "<time>", '
    '"step": "<duration such as 30s, 5m, 1h>"}. Returns one row per series '
    "per step.\n"
    "Rows carry the series labels as columns plus \"timestamp\" and \"value\". "
    "No other keys are accepted (no path, endpoint or method). "
    "Prefer server-side aggregation — sum by (<label>) (...), "
    "avg_over_time(<metric>[<window>]), rate(<counter>[<window>]), "
    "histogram_quantile(<q>, sum by (le) (rate(<metric>_bucket[<window>]))) — "
    "over pulling raw series. Counters need rate()/increase() before "
    "aggregation. Keep range queries to a sensible number of steps.\n"
    'Example: {"query": "sum by (<label>) (rate(<counter_metric>[5m]))", '
    '"start": "<start>", "end": "<end>", "step": "1m"}'
)

__all__ = ["AUTHORING_GUIDANCE"]
