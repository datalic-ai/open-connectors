"""Query-writing guidance for Apache Druid, shown to the model that authors a query.

The engine's author prompt is dialect-agnostic; db-core
(:func:`datalic_db_core.authoring_guidance`) asks the registered connector
for its ``authoring_guidance`` attribute. The text lives here because the
shape of a query Druid will accept belongs to this connector.

Symptoms it prevents: models wrote ``ORDER BY <metric>`` on a plain
(non-aggregated) scan, which Druid refuses (a scan may only be ordered by
``__time``), and filtered time with string comparisons that skip segment
pruning.

The text describes structure only (placeholders, no business vocabulary).
"""

from __future__ import annotations

AUTHORING_GUIDANCE = (
    "Write ONE Druid SQL SELECT statement (Calcite-based SQL). Identifiers are "
    "case-sensitive; quote them with double quotes (\"<column>\"). Datasources "
    "live in the \"druid\" schema; reference them by bare name.\n"
    "- Every datasource has a primary time column \"__time\" (TIMESTAMP). Filter "
    "it first so Druid can prune segments: "
    "WHERE \"__time\" >= TIMESTAMP '<yyyy-mm-dd>' AND \"__time\" < CURRENT_TIMESTAMP.\n"
    "- Bucket time with TIME_FLOOR(\"__time\", 'P1D') or FLOOR(\"__time\" TO <unit>).\n"
    "- A query WITHOUT GROUP BY may only ORDER BY \"__time\"; to order by any other "
    "column, aggregate (GROUP BY) first.\n"
    "- COUNT(DISTINCT <col>) is approximate by default; APPROX_COUNT_DISTINCT and "
    "APPROX_QUANTILE_DS(<col>, 0.5) are the cheap sketch functions.\n"
    "- Always end with LIMIT <n>.\n"
    "Read-only: INSERT / REPLACE ingestion, EXTERN(...) and the http / s3 / "
    "localfiles / inline table functions are refused."
)

__all__ = ["AUTHORING_GUIDANCE"]
