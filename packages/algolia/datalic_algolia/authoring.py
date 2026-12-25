"""Query-writing guidance for Algolia, shown to the model that authors a query.

db-core (:func:`datalic_db_core.authoring_guidance`) asks the registered
connector for this text; it lives here because the request shape belongs to
this connector's ``execute()``. Symptom it prevents: a model writing a client
SDK call, a URL or SQL, which ``execute()`` cannot parse.

Structure only — placeholders, no business vocabulary.
"""

from __future__ import annotations

AUTHORING_GUIDANCE = (
    "Write the query as ONE JSON object: Algolia search parameters plus an "
    '"index" key naming the target index — no SDK call, no URL, no SQL. '
    'Shape: {"index": "<index>", "query": "<text>", "filters": "<expression>", '
    '"facets": [...], "hitsPerPage": <n>, "page": <n>, '
    '"attributesToRetrieve": [...]}. "query": "" matches every record. '
    "filters syntax: <attribute>:<value>, <attribute>:\\\"<value with spaces>\\\", "
    "<numeric_attribute> >= <n>, <numeric_attribute>:<low> TO <high>, joined "
    "with AND / OR / NOT and parentheses. Each attribute's roles in the "
    "schema say what the index allows: filters only on \"filterable\" "
    "attributes, facets only on \"facetable\" ones, and \"query\" text "
    "matches only \"searchable\" ones. For a number of matching records set "
    '"hitsPerPage": 0 with no "facets": the count comes back as one row '
    '(count). For counts per value set "hitsPerPage": 0 and list the '
    'attributes in "facets" — each value comes back as one row (facet, '
    "value, count) and numeric facets add a row with min, max, avg, sum. "
    '"op": "facet_search" with "facetName" and '
    '"facetQuery" searches the values of one facet; "op": "browse" pages '
    "every record (pass the returned cursor back as \"cursor\"). There is no "
    "sorting at query time (sorting comes from the index's replicas) and no "
    "raw-vector search. Read-only: only these operations run.\n"
    "Example: "
    '{"index": "<index>", "query": "", "filters": "<numeric_attribute> >= <low>", '
    '"facets": ["<keyword_attribute>"], "hitsPerPage": 0}'
)

__all__ = ["AUTHORING_GUIDANCE"]
