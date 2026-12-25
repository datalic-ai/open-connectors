"""Query-writing guidance for TDengine, shown to the model that authors a query.

The engine's author prompt is dialect-agnostic; it asks db-core
(:func:`datalic_db_core.authoring_guidance`) for a per-dialect note, and
db-core asks the registered connector for this text. It lives here because
the request shape belongs to this connector's ``execute()``.

The text describes structure only (placeholders, no business vocabulary).
"""

from __future__ import annotations

AUTHORING_GUIDANCE = (
    "Write ONE TDengine SQL statement as a plain string: SELECT, SHOW or "
    "DESCRIBE only. No semicolon-separated batches; INSERT, SELECT ... INTO, "
    "CREATE, ALTER, DROP, DELETE and admin statements are refused.\n"
    "Data lives in super tables (one schema, many child tables told apart by "
    "TAGS) and normal tables. Query the super table and filter or group on "
    "its tags; the first column is the row timestamp.\n"
    "Time-series clauses: WHERE <ts_column> >= NOW - 1h; "
    "INTERVAL(<duration>) with _wstart / _wend for windows; FILL(NULL|PREV|LINEAR); "
    "PARTITION BY <tag> to aggregate per series; tbname is the child-table "
    "name. A SELECT without LIMIT is capped to the requested row count.\n"
    "Example: SELECT _wstart, <tag>, AVG(<metric_column>) FROM <db>.<super_table> "
    "WHERE <ts_column> >= NOW - 1d PARTITION BY <tag> INTERVAL(1h)"
)

__all__ = ["AUTHORING_GUIDANCE"]
