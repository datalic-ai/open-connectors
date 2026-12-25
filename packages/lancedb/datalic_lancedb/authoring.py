"""Query-writing guidance for LanceDB, shown to the model that authors a query.

db-core (:func:`datalic_db_core.authoring_guidance`) asks the registered
connector for this text; it lives here because the request shape belongs to
this connector's ``execute()``. Symptom it prevents: a model writing Python
API calls or a full SQL statement, which ``execute()`` cannot run.

Structure only — placeholders, no business vocabulary.
"""

from __future__ import annotations

AUTHORING_GUIDANCE = (
    "Write the query as ONE JSON object naming an op and a table — no Python, "
    'no full SQL statement. Ops: "scan" reads rows: {"op": "scan", "table": '
    '"<table>", "where": "<predicate>", "select": ["<column>", ...], "limit": '
    '<n>, "offset": <n>}; "count" counts rows: {"op": "count", "table": '
    '"<table>", "where": "<predicate>"}; "fts" is full-text search on a column '
    'with a full-text index: {"op": "fts", "table": "<table>", "text": '
    '"<words>", "limit": <n>}; "search" is nearest-neighbour search and needs a '
    'ready vector: {"op": "search", "table": "<table>", "vector": [...], '
    '"column": "<vector_column>", "metric": "cosine", "where": "<predicate>", '
    '"limit": <n>}. "where" is only a SQL boolean expression (the part after '
    "WHERE): <column> = '<text>', <column> >= <n>, <column> IN ('<a>', '<b>'), "
    "<column> IS NULL, array_has(<list_column>, '<v>'), joined with AND / OR / "
    "NOT — no subqueries, no semicolons. There is no grouping or aggregation "
    'op: use "count" with a where per value, or read rows with "scan". Search '
    "rows carry _distance (lower is closer). Read-only: only these ops run.\n"
    "Example: "
    '{"op": "count", "table": "<table>", "where": "<numeric_column> >= <low> AND '
    "<keyword_column> = '<value>'\"}"
)

__all__ = ["AUTHORING_GUIDANCE"]
