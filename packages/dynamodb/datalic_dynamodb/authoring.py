"""Query-writing guidance for DynamoDB, shown to the model that authors a query.

The engine's author prompt is dialect-agnostic; it asks db-core
(:func:`datalic_db_core.authoring_guidance`) for a per-dialect note, and
db-core asks the registered connector for this text. It lives here
because the PartiQL request shape belongs to this connector's ``execute()``.

The text describes structure only (placeholders, no business vocabulary).
"""

from __future__ import annotations

AUTHORING_GUIDANCE = (
    'A PartiQL SELECT: SELECT * FROM "<table>" WHERE "<partition key>" = '
    "'<value>' (a Query), or SELECT * FROM \"<table>\".\"<index>\" WHERE ... "
    "for a secondary index. Without a key condition it scans. "
    "DynamoDB PartiQL has no GROUP BY, COUNT, SUM, AVG, MIN or MAX: to answer "
    "a count, a total or a breakdown, SELECT the attributes the figure needs "
    "(the grouping attribute and the measured one) from the matching items; "
    "the items are counted or totalled after they are read."
)

__all__ = ["AUTHORING_GUIDANCE"]
