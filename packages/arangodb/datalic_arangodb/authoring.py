"""Query-writing guidance for ArangoDB, shown to the model that authors a query.

The engine's author prompt is dialect-agnostic; db-core
(:func:`datalic_db_core.authoring_guidance`) asks this connector for its
note. It lives here because the accepted request shape belongs to this
connector's ``execute()``.

The text describes structure only (placeholders, no business vocabulary).
"""

from __future__ import annotations

AUTHORING_GUIDANCE = (
    "Write ONE AQL query as a plain string (or as a JSON object "
    '{"query": "<aql>", "bindVars": {"<name>": <value>}} when you bind '
    "values). It must start with FOR, LET, RETURN or WITH and end with RETURN. "
    "Shapes:\n"
    "- Scan: FOR d IN <collection> FILTER d.<field> == @v SORT d.<field> DESC "
    "LIMIT 50 RETURN d\n"
    "- Group: FOR d IN <collection> COLLECT k = d.<dimension_field> "
    "AGGREGATE n = COUNT(1), total = SUM(d.<numeric_field>) SORT n DESC "
    "RETURN {k, n, total}\n"
    "- Traverse: FOR v, e, p IN 1..2 OUTBOUND '<collection>/<key>' "
    "<edge_collection> RETURN {v: v.<field>, e: e.<field>}  (or "
    "... IN 1..2 ANY @start GRAPH '<graph>' ...)\n"
    "- Subquery: LET xs = (FOR x IN <collection> RETURN x.<field>) RETURN LENGTH(xs)\n"
    "Backtick-quote a collection or attribute name that is an AQL keyword "
    "or contains special characters. Return objects with named attributes so "
    "results become columns. Read-only: INSERT, UPDATE, REPLACE, REMOVE, "
    "UPSERT, user-defined functions (NS::FN) and SLEEP/CALL/APPLY/V8 are "
    "refused, as is ';'."
)

__all__ = ["AUTHORING_GUIDANCE"]
