"""Query-writing guidance for Apache Pinot, shown to the model that authors a query.

The engine's author prompt is dialect-agnostic; db-core
(:func:`datalic_db_core.authoring_guidance`) asks the registered connector
for its ``authoring_guidance`` attribute. The text lives here because the
shape of a query Pinot will accept belongs to this connector.

Symptoms it prevents: a query with no LIMIT silently returned only 10 rows
(Pinot's default selection limit), joins and subqueries failed on the
single-stage engine, and SET / OPTION(...) query options were refused by
the read-only guard.

The text describes structure only (placeholders, no business vocabulary).
"""

from __future__ import annotations

AUTHORING_GUIDANCE = (
    "Write ONE Pinot SQL SELECT statement against a single table — no joins, no "
    "subqueries, no CTEs (the default single-stage engine does not run them). "
    "Quote identifiers with double quotes (\"<column>\"); reference the table by "
    "its bare name.\n"
    "- Always end with LIMIT <n>: without it Pinot returns only 10 rows. Page with "
    "LIMIT <offset>, <n>.\n"
    "- Aggregations: COUNT(*), SUM, MIN, MAX, AVG, DISTINCTCOUNT(<col>), "
    "DISTINCTCOUNTHLL(<col>), PERCENTILETDIGEST(<col>, <pct>).\n"
    "- Time bucketing: DATETRUNC('<unit>', <time_col>) or "
    "DATETIMECONVERT(<time_col>, '<in_format>', '<out_format>', '<granularity>').\n"
    "- Every non-aggregated SELECT column must appear in GROUP BY; ORDER BY may "
    "use an aggregate alias.\n"
    "Read-only: SET / OPTION(...) query options, INSERT ... FROM FILE and "
    "groovy(...) are refused."
)

__all__ = ["AUTHORING_GUIDANCE"]
