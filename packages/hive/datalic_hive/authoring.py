"""Query-writing guidance for Hive and Spark SQL, shown to the model that authors a query.

The engine's author prompt is dialect-agnostic; db-core
(:func:`datalic_db_core.authoring_guidance`) asks the registered connector
for its ``authoring_guidance`` attribute. The text lives here because the
shape of a query HiveServer2 will accept belongs to this connector family.

Symptoms it prevents: models double-quoted identifiers (a string literal in
HiveQL, so the query compared against a constant), wrote ``LIMIT n OFFSET m``
on Hive (Hive spells it ``LIMIT m, n``), and left out a partition filter on
huge partitioned tables.

The text describes structure only (placeholders, no business vocabulary).
"""

from __future__ import annotations

_COMMON = (
    "Quote identifiers with backticks (`<column>`); double quotes make a STRING "
    "literal, not an identifier. Qualify tables as `<database>`.`<table>`.\n"
    "- On partitioned tables, filter the partition column(s) first so only the "
    "needed partitions are read.\n"
    "- Strings are STRING; cast with CAST(<expr> AS STRING / BIGINT / DOUBLE / DATE).\n"
    "- Dates: to_date(<col>), date_format(<col>, 'yyyy-MM'), datediff(<a>, <b>).\n"
    "- Arrays/maps: explode via LATERAL VIEW explode(<array_col>) <alias> AS <item>.\n"
    "- Always cap results with LIMIT <n>.\n"
)

HIVE_AUTHORING_GUIDANCE = (
    "Write ONE HiveQL SELECT statement. " + _COMMON
    + "- Paging is LIMIT <offset>, <n> (there is no OFFSET keyword).\n"
    "- A subquery in FROM must have an alias.\n"
    "Read-only: INSERT / LOAD DATA / ADD JAR / SET, TRANSFORM ... USING, "
    "reflect() / java_method() are refused."
)

SPARK_AUTHORING_GUIDANCE = (
    "Write ONE Spark SQL SELECT statement. " + _COMMON
    + "- Three-part names <catalog>.<database>.<table> work on Spark 3.4+.\n"
    "- Paging is LIMIT <n> OFFSET <m>; QUALIFY is not supported, filter a "
    "window function in an outer query instead.\n"
    "Read-only: INSERT / CACHE / REFRESH / SET, TRANSFORM ... USING, reflect() / "
    "java_method() and direct file reads like parquet.`<path>` are refused."
)

IMPALA_AUTHORING_GUIDANCE = (
    "Write ONE Impala SQL SELECT statement.\n"
    "- Quote identifiers with backticks (`<column>`); double quotes make a STRING literal. "
    "Qualify tables as `<database>`.`<table>`.\n"
    "- On partitioned tables, filter the partition column(s) first.\n"
    "- Cast with CAST(<expr> AS STRING / BIGINT / DOUBLE / TIMESTAMP).\n"
    "- Dates: trunc(<ts>, 'MM'), date_trunc('month', <ts>), extract(year FROM <ts>), "
    "datediff(<a>, <b>), from_timestamp(<ts>, 'yyyy-MM').\n"
    "- Paging is LIMIT <n> OFFSET <m> and needs an ORDER BY.\n"
    "- Always cap results with LIMIT <n>.\n"
    "Read-only: INSERT / UPSERT / LOAD DATA / COMPUTE STATS / INVALIDATE METADATA / REFRESH / SET are refused."
)

AUTHORING_GUIDANCE = HIVE_AUTHORING_GUIDANCE

__all__ = ["AUTHORING_GUIDANCE", "HIVE_AUTHORING_GUIDANCE", "IMPALA_AUTHORING_GUIDANCE", "SPARK_AUTHORING_GUIDANCE"]
