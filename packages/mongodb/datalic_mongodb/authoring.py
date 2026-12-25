"""Query-writing guidance for MongoDB, shown to the model that authors a query.

The engine's author prompt is dialect-agnostic; it asks db-core
(:func:`datalic_db_core.authoring_guidance`) for a per-dialect note, and
db-core asks the registered connector for this text. It lives here
because the request shape belongs to this connector's ``execute()``.

Symptom it prevents: with no note, models wrote mongo-shell syntax
(``db.getCollection(...).aggregate(...)``), which ``execute()`` cannot
parse — it accepts a JSON object only.

The text describes structure only (placeholders, no business vocabulary).
"""

from __future__ import annotations

AUTHORING_GUIDANCE = (
    "Write the query as ONE JSON object, not mongo-shell code — never "
    "db.getCollection(...), db.<name>.find(...), .aggregate(...) or "
    "JavaScript. Two shapes are accepted:\n"
    '- Aggregation: {"collection": "<collection>", "pipeline": [<stage>, ...]} '
    "where each stage is a JSON object such as $match, $group, $project, "
    "$sort, $limit, $lookup, $unwind.\n"
    '- Find: {"collection": "<collection>", "filter": {...}, '
    '"projection": {...}, "sort": {"<field>": 1}, "limit": <n>}.\n'
    "\"collection\" is required in both. Use JSON values only (strings, "
    "numbers, booleans, null, objects, arrays) — no ISODate(...), "
    "ObjectId(...) or other shell constructors; to compare a stored date "
    "against a literal, convert the literal inside $expr with "
    "$dateFromString. "
    "Read-only: $out, $merge and server-side JavaScript are refused.\n"
    "Example: "
    '{"collection": "<collection>", "pipeline": ['
    '{"$match": {"<field>": "<value>"}}, '
    '{"$group": {"_id": "$<dimension_field>", "n": {"$sum": 1}, '
    '"total": {"$sum": "$<numeric_field>"}}}, '
    '{"$sort": {"n": -1}}, {"$limit": 50}]}'
)

__all__ = ["AUTHORING_GUIDANCE"]
