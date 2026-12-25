"""Query-writing guidance for Firebolt, shown to the model that authors a query.

The engine's author prompt is dialect-agnostic; db-core
(:func:`datalic_db_core.authoring_guidance`) asks the registered connector
for its ``authoring_guidance`` attribute. The text lives here because the
shape of a query Firebolt accepts belongs to this connector.

Symptoms it prevents: models reached for Snowflake/BigQuery spellings
(``QUALIFY`` with backtick identifiers, ``DATEADD``), and for the external
``READ_PARQUET`` / ``READ_CSV`` table functions, which the read-only guard
refuses.

The text describes structure only (placeholders, no business vocabulary).
"""

from __future__ import annotations

AUTHORING_GUIDANCE = (
    "Write ONE Firebolt SQL SELECT statement (PostgreSQL-flavoured). Unquoted "
    "identifiers are folded to lower case; quote mixed-case names with double "
    "quotes (\"<Column>\"). Tables live in a schema, usually \"public\".\n"
    "- Casts: <expr>::TEXT, <expr>::BIGINT, CAST(<expr> AS DOUBLE PRECISION).\n"
    "- Time: DATE_TRUNC('<unit>', <ts>), <ts> - INTERVAL '<n> <unit>', "
    "EXTRACT(<field> FROM <ts>).\n"
    "- Arrays are first-class: ARRAY_AGG, UNNEST, array lambda functions.\n"
    "- Cheap approximations: APPROX_COUNT_DISTINCT(<col>), "
    "APPROX_PERCENTILE(<col>, 0.5).\n"
    "- Page with LIMIT <n> OFFSET <m>; always include LIMIT on detail queries.\n"
    "Read-only: INSERT / UPDATE / DELETE / COPY, engine statements, SET, and the "
    "external table functions (READ_PARQUET, READ_CSV, LIST_OBJECTS, ...) are refused."
)

__all__ = ["AUTHORING_GUIDANCE"]
