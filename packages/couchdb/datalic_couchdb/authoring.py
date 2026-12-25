"""Query-writing guidance for CouchDB, shown to the model that authors a query.

db-core's ``authoring_guidance`` asks the registered connector for this
text; it lives here because the request shape belongs to this
connector's ``execute()``. It describes structure only (placeholders, no
business vocabulary).

Symptom it prevents: without a note, models write Mango as a bare
selector with no database, or reach for JavaScript map functions (temporary
views do not exist in CouchDB 2+), neither of which ``execute()`` accepts.
"""

from __future__ import annotations

AUTHORING_GUIDANCE = (
    "Write the query as ONE JSON object — never curl commands, URLs or "
    "JavaScript. Two shapes are accepted:\n"
    '- Mango find: {"database": "<database>", "selector": {"<field>": '
    '{"$gt": <value>}}, "fields": ["<field>", ...], "sort": '
    '[{"<field>": "asc"}], "limit": <n>}. "selector" is required; '
    "operators are $eq $ne $lt $lte $gt $gte $in $nin $exists $type $size "
    "$mod $regex $all $elemMatch $allMatch $keyMapMatch $beginsWith and the "
    "combinators $and $or $nor $not. Nested fields use dot paths "
    '("<field>.<subfield>"). Sorting needs an index on the sort fields.\n'
    '- View read (an existing design-document view, the native way to '
    'aggregate): {"database": "<database>", "view": "<design_doc>/<view>", '
    '"params": {"group_level": 1, "reduce": true, "startkey": <key>, '
    '"endkey": <key>, "limit": <n>}}.\n'
    "Mango has no group-by or count; aggregate with a view when one exists, "
    "otherwise fetch only the needed fields. Values are plain JSON. "
    "Read-only: system databases (names starting with _) and any key or "
    "operator not listed above are refused."
)

__all__ = ["AUTHORING_GUIDANCE"]
