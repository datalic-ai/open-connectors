"""Query-writing guidance for QuestDB, shown to the model that authors a query.

The engine's author prompt is dialect-agnostic; db-core asks the registered
connector for this note. It lives here because the accepted statement shape
is enforced by this connector's read guard.

The text describes structure only (placeholders, no business vocabulary).
"""

from __future__ import annotations

AUTHORING_GUIDANCE = (
    "Write ONE QuestDB SQL statement as a plain string, starting with SELECT or "
    "WITH (EXPLAIN <select> and SHOW TABLES / SHOW COLUMNS FROM <table> are also "
    "accepted). No second statement, no INSERT/UPDATE/CREATE/ALTER/DROP/COPY, no "
    "SELECT ... INTO. QuestDB time-series extensions are welcome:\n"
    "- Time buckets on the designated timestamp: SELECT <ts_column>, "
    "avg(<numeric_column>) FROM <table> SAMPLE BY 1h FILL(PREV) ALIGN TO CALENDAR\n"
    "- Latest row per key: SELECT * FROM <table> LATEST ON <ts_column> "
    "PARTITION BY <symbol_column>\n"
    "- Time filters with interval strings: WHERE <ts_column> IN '<yyyy-mm-dd>' "
    "or WHERE <ts_column> > dateadd('d', -7, now())\n"
    "- Time-aligned joins: <table_a> ASOF JOIN <table_b> ON (<symbol_column>)\n"
    "Quote identifiers with double quotes when they collide with keywords "
    "(\"<column>\"); string literals use single quotes. Use count() for row "
    "counts and count_distinct(<column>) for distinct counts."
)

__all__ = ["AUTHORING_GUIDANCE"]
