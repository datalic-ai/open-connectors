"""Query-writing guidance for Azure Cosmos DB for NoSQL, shown to the model
that authors a query.

The engine's author prompt is dialect-agnostic; db-core asks the registered
connector for this note. Cosmos SQL looks like ANSI SQL but is not: there are
no table joins (JOIN only unrolls an array inside one item), no HAVING, no
IS NULL, and every path hangs off the FROM alias. Without a note, models write
ANSI SQL that the service rejects. The text describes structure only.
"""

from __future__ import annotations

AUTHORING_GUIDANCE = (
    "Write ONE Cosmos DB for NoSQL SELECT, sent as a JSON object: "
    '{"container": "<container>", "query": "SELECT ... FROM c ...", '
    '"parameters": [{"name": "@p", "value": <value>}]}\n'
    "- One container per query; FROM names the container alias (c). Every field "
    "is a path off that alias: c.<field>, c.<map>.<key>, c[\"<field with spaces>\"].\n"
    "- JOIN only unrolls an array inside the same item "
    "(FROM c JOIN t IN c.<array_field>) — there are no joins between items or containers.\n"
    "- Allowed: SELECT [VALUE] [TOP n] [DISTINCT], WHERE, ORDER BY, GROUP BY, "
    "OFFSET <n> LIMIT <m>, IN, BETWEEN, LIKE, EXISTS(<subquery>), ARRAY(<subquery>), "
    "and built-in functions (COUNT, SUM, AVG, MIN, MAX, IS_DEFINED, IS_NULL, "
    "IS_NUMBER, LOWER, CONTAINS, STARTSWITH, ARRAY_CONTAINS, ARRAY_LENGTH, "
    "DateTimePart, DateTimeBin, IIF, ...).\n"
    "- Not available: HAVING, CASE, IS NULL (use IS_NULL(c.<field>) / "
    "NOT IS_DEFINED(c.<field>)), comments, user-defined functions (udf.*).\n"
    "- A total over the container: SELECT VALUE COUNT(1) FROM c WHERE ...\n"
    "- Breakdowns: SELECT c.<dimension_field> AS k, COUNT(1) AS n, SUM(c.<numeric_field>) AS s "
    "FROM c GROUP BY c.<dimension_field> (GROUP BY cannot be combined with ORDER BY; sort "
    "the small result yourself).\n"
    "- Put literal values in parameters (@name) rather than splicing them into the text.\n"
    "Read-only: only SELECT is accepted; anything else is refused.\n"
    "Example: "
    '{"container": "<container>", "query": "SELECT TOP 50 c.id, c.<field> FROM c '
    'WHERE c.<field> = @v ORDER BY c.<numeric_field> DESC", '
    '"parameters": [{"name": "@v", "value": "<value>"}]}'
)

__all__ = ["AUTHORING_GUIDANCE"]
