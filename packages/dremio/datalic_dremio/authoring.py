"""Query-writing guidance for Dremio, shown to the model that authors a query.

The engine's author prompt is dialect-agnostic; db-core
(:func:`datalic_db_core.authoring_guidance`) asks the registered connector
for its ``authoring_guidance`` attribute. The text lives here because the
shape of a query Dremio will accept belongs to this connector.

Symptoms it prevents: models wrote two-part ``schema.table`` names for a
dataset that lives several folders deep (Dremio paths are
``<source-or-space>.<folder>...<dataset>``), and quoted identifiers with
backticks, which Dremio rejects.

The text describes structure only (placeholders, no business vocabulary).
"""

from __future__ import annotations

AUTHORING_GUIDANCE = (
    "Write ONE Dremio SQL SELECT statement (ANSI SQL, Calcite-based). A dataset "
    "is addressed by its full path: <source or space>.<folder>...<dataset>; quote "
    "every path segment with double quotes when it has mixed case, spaces or "
    "dots: \"<space>\".\"<folder>\".\"<dataset>\". Never use backticks.\n"
    "- Page with LIMIT <n> [OFFSET <m>] or FETCH FIRST <n> ROWS ONLY.\n"
    "- Dates: DATE_TRUNC('MONTH', <col>), TO_DATE(<text>, 'YYYY-MM-DD'), "
    "CAST(<col> AS TIMESTAMP).\n"
    "- Semi-structured: CONVERT_FROM(<col>, 'JSON'), FLATTEN(<list_col>), "
    "<struct_col>['<field>'].\n"
    "- Always end with LIMIT <n>.\n"
    "Read-only: CREATE / INSERT / MERGE / COPY INTO / OPTIMIZE / VACUUM, ALTER "
    "statements and EXTERNAL_QUERY(...) are refused."
)

__all__ = ["AUTHORING_GUIDANCE"]
