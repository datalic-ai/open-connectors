"""Query-writing guidance for Typesense, shown to the model that authors a query.

db-core (:func:`datalic_db_core.authoring_guidance`) asks the registered
connector for this text; it lives here because the request shape belongs to
this connector's ``execute()``. Symptom it prevents: a model writing a
``curl`` URL or SQL, which ``execute()`` cannot parse.

Structure only — placeholders, no business vocabulary.
"""

from __future__ import annotations

AUTHORING_GUIDANCE = (
    "Write the query as ONE JSON object: Typesense search parameters plus a "
    '"collection" key naming the target collection — no HTTP verb, no URL, '
    'no SQL. Shape: {"collection": "<collection>", "q": "<text or *>", '
    '"query_by": "<field>,<field>", "filter_by": "<expression>", '
    '"facet_by": "<field>", "sort_by": "<field>:desc", "group_by": "<field>", '
    '"per_page": <n ≤ 250>, "page": <n>, "include_fields": "<field>,<field>"}. '
    '"q": "*" matches every document; "query_by" is required for any other '
    "text. filter_by syntax: <field>:=<value>, <field>:!=<value>, "
    "<field>:>=<n>, <field>:[<low>..<high>], <field>:=[<a>,<b>], joined with "
    "&& / || and parentheses; wrap values with spaces in backticks. "
    "filter_by, facet_by, sort_by and group_by need fields declared facet / "
    "sort in the schema (see the field descriptions). For counts per value "
    'set "per_page": 0 and "facet_by" — each value comes back as one row '
    "(facet, value, count) and numeric facets add a row with min, max, avg, "
    "sum. Read-only: only search runs.\n"
    "Example: "
    '{"collection": "<collection>", "q": "*", "filter_by": "<numeric_field>:>=<low>", '
    '"facet_by": "<keyword_field>", "per_page": 0}'
)

__all__ = ["AUTHORING_GUIDANCE"]
