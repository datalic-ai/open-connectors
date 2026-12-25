"""Query-writing guidance for Firestore, shown to the model that authors a query.

The engine's author prompt is dialect-agnostic; db-core asks the registered
connector for this note (``datalic_db_core.authoring_guidance``). It lives
here because the request shape belongs to this connector's ``execute()``.

Firestore has no text query language, so without a note models write
JavaScript SDK chains (``db.collection(...).where(...)``) or SQL, neither of
which ``execute()`` accepts. The text describes structure only.
"""

from __future__ import annotations

AUTHORING_GUIDANCE = (
    "Write the query as ONE JSON object, not SDK code — never "
    "db.collection(...).where(...), never SQL. Shape:\n"
    '{"collection": "<collection path>", "where": [["<field>", "<op>", <value>], ...], '
    '"order_by": [["<field>", "asc"|"desc"]], "limit": <n>, "offset": <n>, '
    '"select": ["<field>", ...]}\n'
    "- \"collection\" is required: a root collection id or a subcollection path "
    "\"<collection>/<document id>/<subcollection>\". Add \"collection_group\": true "
    "to query every collection with that id.\n"
    "- \"where\" is a list of [field, operator, value] (all must match) or a "
    'composite {"or": [<condition>, ...]} / {"and": [...]}. Operators: ==, !=, <, '
    "<=, >, >=, array-contains, array-contains-any, in, not-in (in / not-in / "
    "array-contains-any take a list of at most 30 values). Dotted field paths "
    "reach into maps: \"<map_field>.<key>\".\n"
    "- Server-side aggregation instead of rows: "
    '"aggregate": {"<alias>": {"count": null}, "<alias2>": {"sum": "<numeric_field>"}, '
    '"<alias3>": {"avg": "<numeric_field>"}} (at most 5; cannot be combined with select).\n'
    "- Firestore has no GROUP BY or JOIN: to break a total down by a field, run one "
    "aggregate query per value, or read the rows and group them yourself.\n"
    "- Inequality filters and order_by on different fields may need a composite "
    "index; if the query fails asking for an index, simplify the filter.\n"
    "- Values are JSON literals (strings, numbers, booleans, null, lists, maps). "
    "To compare a timestamp field write the value as {\"$timestamp\": \"<ISO-8601>\"}, "
    "e.g. [\"<timestamp_field>\", \">=\", {\"$timestamp\": \"<YYYY-MM-DD>T00:00:00Z\"}]; "
    "a plain string never matches a stored timestamp.\n"
    "Read-only: any write (set, update, delete, batch, transaction) is refused.\n"
    "Example: "
    '{"collection": "<collection>", "where": [["<field>", "==", "<value>"]], '
    '"order_by": [["<numeric_field>", "desc"]], "limit": 50}'
)

__all__ = ["AUTHORING_GUIDANCE"]
