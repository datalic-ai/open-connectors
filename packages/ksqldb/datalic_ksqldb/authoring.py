"""Query-writing guidance for ksqlDB, shown to the model that authors a query.

The engine's author prompt is dialect-agnostic; db-core asks the connector for
this note. It lives here because what ksqlDB accepts as a read belongs to this
connector. Symptoms it prevents: GROUP BY in a pull query (ksqlDB refuses
it), an unbounded push query, and CREATE ... AS SELECT to "save" a result.
Structure only — placeholders, no business vocabulary.
"""

from __future__ import annotations

AUTHORING_GUIDANCE = (
    "Write ONE ksqlDB statement ending with ';'. Objects are STREAMs (append-only event logs on a "
    "Kafka topic) and TABLEs (latest value per key).\n"
    "- Pull query (default): SELECT <cols> FROM <table_or_stream> [WHERE <cond>] [LIMIT <n>]; "
    "It reads the current state of a TABLE, or scans a STREAM's topic from the start. "
    "Pull queries cannot GROUP BY, aggregate, JOIN or ORDER BY: select the rows and let the "
    "rows be counted and summed afterwards. A TABLE built with GROUP BY already holds aggregates.\n"
    "- Push query: add EMIT CHANGES to watch new changes. It is cut off after a few seconds "
    "and a row cap, so its rows are a sample of changes, not a total.\n"
    "- Identifiers are case-insensitive unless back-quoted (`<Name>`); strings use single quotes. "
    "Time: WHERE ROWTIME >= '<yyyy-mm-ddThh:mm:ss>' on streams.\n"
    "- Also allowed: SHOW STREAMS; SHOW TABLES; LIST TOPICS; DESCRIBE <name>; EXPLAIN <query id>;\n"
    "Read-only: CREATE, INSERT, DROP, TERMINATE, ALTER, PAUSE, RESUME, SET, DEFINE, RUN SCRIPT and "
    "PRINT are refused."
)

__all__ = ["AUTHORING_GUIDANCE"]
