"""Query-writing guidance for RavenDB (RQL), shown to the model that authors a query.

db-core's ``authoring_guidance`` asks the registered connector for this
text; it lives here because the request shape belongs to this
connector's ``execute()``. Structure only — placeholders, no business
vocabulary.

Symptom it prevents: models default to SQL (``SELECT ... FROM``) or to
JavaScript projections (``select { ... }``), which RQL either cannot parse
or this connector refuses.
"""

from __future__ import annotations

AUTHORING_GUIDANCE = (
    "Write ONE RQL (RavenDB Query Language) statement as plain text — not "
    "SQL and not client-API code. Clause order: from <Collection> (or "
    "from index '<IndexName>', or from @all_docs) → group by <field> → "
    "where <predicate> → order by <field> [as long|double|alphanumeric] "
    "[desc] → load → select <field> [as <alias>], ... → include → "
    "limit <n> [offset <m>].\n"
    "- Filter: where <field> = '<value>' and <field> between <a> and <b>; "
    "functions: search(<field>, '<terms>'), exists(<field>), "
    "startsWith(<field>, '<prefix>'), regex(<field>, '<pattern>'), id().\n"
    "- Aggregate: from <Collection> group by <field> select key() as "
    "<alias>, count() as n, sum(<numeric_field>) as total. Only count() and "
    "sum() aggregate; in a group-by query, where filters the GROUPS "
    "(key or aggregates), not the documents.\n"
    "- Nested fields use dots: <field>.<subfield>. Quote names with spaces "
    "or keywords: '<Name With Space>'.\n"
    "Read-only: braces (JavaScript projections), declare function, update "
    "and multiple statements are refused.\n"
    "Example: from <Collection> where <field> > 10 order by <field> as "
    "double desc select <field>, <other_field> limit 50"
)

__all__ = ["AUTHORING_GUIDANCE"]
