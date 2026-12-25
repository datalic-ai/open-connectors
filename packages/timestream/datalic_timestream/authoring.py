"""Query-writing guidance for Timestream for LiveAnalytics SQL.

Symptoms it prevents: unqualified table names (Timestream needs
"<database>"."<table>"), selecting a measure by its own name instead of the
measure_name / measure_value::<type> pair on single-measure tables, and
full-history scans without a time filter (billed per byte scanned).
Structure only — placeholders, no business vocabulary.
"""

from __future__ import annotations

AUTHORING_GUIDANCE = (
    "Write ONE Timestream SQL SELECT statement (Presto/Trino-style SQL).\n"
    "- Name tables as \"<database>\".\"<table>\" with double quotes.\n"
    "- Every row has time, measure_name and dimension columns. Multi-measure tables have one "
    "column per measure; single-measure tables keep the value in measure_value::double / "
    "measure_value::bigint / measure_value::varchar — filter with measure_name = '<name>'.\n"
    "- Always filter time first: WHERE time > ago(<n>d) or time BETWEEN <t0> AND <t1>; queries are "
    "billed by the data they scan.\n"
    "- Time buckets: bin(time, 1h), date_trunc('day', time); now(), ago(15m), from_iso8601_timestamp('<t>').\n"
    "- Always cap results with LIMIT <n>.\n"
    "Read-only: UNLOAD and anything but a SELECT are refused."
)

__all__ = ["AUTHORING_GUIDANCE"]
