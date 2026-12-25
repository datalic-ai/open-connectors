"""Query-writing guidance for turbopuffer, shown to the model that authors a query.

db-core (:func:`datalic_db_core.authoring_guidance`) asks the registered
connector for this text; it lives here because the request shape belongs to
this connector's ``execute()``. Symptom it prevents: a model writing SDK calls,
a URL or SQL, which ``execute()`` cannot run.

Structure only — placeholders, no business vocabulary.
"""

from __future__ import annotations

AUTHORING_GUIDANCE = (
    "Write the query as ONE JSON object: a turbopuffer query body plus a "
    '"namespace" key — no SDK call, no URL, no SQL. Rows: {"namespace": '
    '"<namespace>", "rank_by": [...], "top_k": <n>, "filters": [...], '
    '"include_attributes": ["<attr>", ...]}. rank_by is ["<attr>", "asc"|"desc"] '
    'for ordered rows, ["<text_attr>", "BM25", "<words>"] for full-text '
    'ranking, or ["vector", "ANN", [<numbers>]] for nearest neighbours (needs a '
    "ready vector). filters are nested lists: [\"<attr>\", \"Eq\", <value>], "
    "NotEq, In / NotIn with a list, Lt, Lte, Gt, Gte, Glob, Contains, "
    'ContainsAny, combined as ["And", [<filter>, ...]], ["Or", [...]], '
    '["Not", <filter>]. For counts and sums use "aggregate_by": {"<label>": '
    '["Count"]} or {"<label>": ["Sum", "<numeric_attr>"]}, optionally with '
    '"group_by": ["<attr>"] and "top_k" as the number of groups — each group '
    "comes back as one row (the group-by attributes plus each label); without "
    "group_by the aggregates are one row. Read-only: only queries run.\n"
    "Example: "
    '{"namespace": "<namespace>", "filters": ["<numeric_attr>", "Gte", 0], '
    '"aggregate_by": {"count": ["Count"], "total": ["Sum", "<numeric_attr>"]}, '
    '"group_by": ["<keyword_attr>"], "top_k": 20}'
)

__all__ = ["AUTHORING_GUIDANCE"]
