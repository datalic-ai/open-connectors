"""Query-writing guidance for Spanner, shown to the model that authors a query.

The engine's author prompt is dialect-agnostic; db-core asks the connector for
its ``authoring_guidance``. A Spanner database speaks one of two dialects, so
the connector instance switches to :data:`POSTGRESQL_GUIDANCE` once it has
seen the database is a PostgreSQL-interface one.

Symptoms it prevents: double-quoted identifiers on GoogleSQL (a string
literal there), ``ILIKE`` / ``::`` casts on GoogleSQL, and backticks on a
PostgreSQL-interface database. Structure only — placeholders, no business
vocabulary.
"""

from __future__ import annotations

GOOGLESQL_GUIDANCE = (
    "Write ONE Spanner GoogleSQL SELECT statement.\n"
    "- Quote identifiers with backticks (`<column>`); double quotes make a STRING literal.\n"
    "- Tables in the default schema are named bare (`<table>`); a named schema is `<schema>`.`<table>`.\n"
    "- Types: INT64, FLOAT64, NUMERIC, STRING, BOOL, DATE, TIMESTAMP, JSON, ARRAY<...>. "
    "Cast with CAST(<expr> AS INT64 / FLOAT64 / STRING) or SAFE_CAST.\n"
    "- Dates: EXTRACT(YEAR FROM <ts>), DATE_TRUNC(<date>, MONTH), TIMESTAMP_TRUNC(<ts>, DAY), "
    "FORMAT_TIMESTAMP('%Y-%m', <ts>).\n"
    "- Case-insensitive match: LOWER(<col>) LIKE '%<text>%' (there is no ILIKE).\n"
    "- Always cap results with LIMIT <n>.\n"
    "Read-only: DML, DDL and sequence functions are refused."
)

POSTGRESQL_GUIDANCE = (
    "Write ONE SELECT statement for a Spanner database with the PostgreSQL interface "
    "(PostgreSQL syntax, Spanner's subset).\n"
    "- Quote identifiers with double quotes (\"<column>\"); tables live in schema public.\n"
    "- Types: bigint, double precision, numeric, varchar/text, boolean, date, timestamptz, jsonb.\n"
    "- Dates: date_trunc('month', <ts>), extract(year from <ts>).\n"
    "- Always cap results with LIMIT <n>.\n"
    "Read-only: DML, DDL and nextval() are refused."
)

AUTHORING_GUIDANCE = GOOGLESQL_GUIDANCE

__all__ = ["AUTHORING_GUIDANCE", "GOOGLESQL_GUIDANCE", "POSTGRESQL_GUIDANCE"]
