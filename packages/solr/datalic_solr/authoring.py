"""Query-writing guidance for Apache Solr, shown to the model that authors a query.

db-core (:func:`datalic_db_core.authoring_guidance`) asks the registered
connector for this text; it lives here because the request shape belongs to
this connector's ``execute()``. Symptom it prevents: a model writing a
``/select?q=...`` URL, a streaming expression or SQL, which ``execute()``
cannot parse or refuses.

Structure only — placeholders, no business vocabulary.
"""

from __future__ import annotations

AUTHORING_GUIDANCE = (
    "Write the query as ONE JSON object in Solr's JSON Request API shape plus "
    'a "collection" key — no URL, no HTTP verb, no SQL, no streaming '
    'expression. Shape: {"collection": "<collection>", "query": "<lucene '
    'query>", "filter": ["<filter query>", ...], "fields": "<field>,<field>", '
    '"limit": <n>, "offset": <n>, "sort": "<field> desc", "facet": {...}, '
    '"params": {"defType": "edismax", "qf": "<field> <field>", ...}}. '
    '"query" and "filter" are Lucene query strings ("*:*" matches all; '
    "<field>:<value>, <field>:\\\"<phrase>\\\", <field>:[<low> TO <high>], AND / OR "
    "/ NOT). For counts, group-bys and metrics set \"limit\": 0 and use the "
    'JSON Facet API in "facet": terms facets {"type": "terms", "field": '
    '"<field>", "limit": <n>, "facet": {...nested...}}, range facets '
    '{"type": "range", "field": "<numeric_field>", "start": <a>, "end": <b>, '
    '"gap": <g>}, query facets {"type": "query", "q": "<query>"}, and stat '
    'functions as strings: "sum(<field>)", "avg(<field>)", "min(<field>)", '
    '"max(<field>)", "unique(<field>)", "percentile(<field>,50)". Each bucket '
    "comes back as one row: the facet label as the key column, count, and one "
    "column per stat. Facet on string / numeric / date fields, not tokenized "
    "text fields. Read-only: only search runs; parameters that switch the "
    "handler, stream content or fan out to other hosts are refused.\n"
    "Example: "
    '{"collection": "<collection>", "query": "*:*", "filter": ["<numeric_field>:[<low> TO *]"], '
    '"limit": 0, "facet": {"by_<dimension>": {"type": "terms", "field": "<keyword_field>", '
    '"limit": 20, "facet": {"total": "sum(<numeric_field>)"}}}}'
)

__all__ = ["AUTHORING_GUIDANCE"]
