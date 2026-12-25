"""Query-writing guidance for Meilisearch, shown to the model that authors a query.

The engine's author prompt is dialect-agnostic; it asks db-core
(:func:`datalic_db_core.authoring_guidance`) for a per-dialect note, and
db-core asks the registered connector for this text. It lives here because
the request shape belongs to this connector's ``execute()``.

Symptom it prevents: with no note, a model writes REST-console syntax
(``POST /indexes/<uid>/search``) or SQL, which ``execute()`` cannot parse —
it accepts one JSON object only.

The text describes structure only (placeholders, no business vocabulary).
"""

from __future__ import annotations

AUTHORING_GUIDANCE = (
    "Write the query as ONE JSON object: the Meilisearch search parameters "
    'plus an "index" key naming the target index — no HTTP verb, no URL '
    "path, no SQL. Shape: "
    '{"index": "<index>", "q": "<text>", "filter": "<expression>", '
    '"facets": [...], "sort": ["<field>:asc"], "limit": <n>, "offset": <n>, '
    '"attributesToRetrieve": [...]}. "q" may be empty to match every '
    "document. filter is a string expression: <field> = <value>, !=, >, >=, "
    "<, <=, <field> <low> TO <high>, IN [...], EXISTS, IS NULL, joined with "
    "AND / OR / NOT and parentheses; quote string values. filter, facets and "
    "sort only work on attributes the index lists as filterable / sortable "
    "(see the field descriptions). For counts per value set \"limit\": 0 and "
    'list the attributes in "facets" — each value comes back as one row '
    "(facet, value, count) and numeric facets add a (facet, min, max) row. "
    "There are no sums or averages: Meilisearch only counts. "
    '"op": "facet_search" with "facetName" and "facetQuery" searches the '
    'values of one facet; "op": "documents" pages raw documents with '
    '"filter", "fields", "limit", "offset". Read-only: only these operations '
    "run.\n"
    "Example: "
    '{"index": "<index>", "q": "", "filter": "<numeric_field> >= <low> AND '
    '<keyword_field> = \\"<value>\\"", "facets": ["<keyword_field>"], "limit": 0}'
)

__all__ = ["AUTHORING_GUIDANCE"]
