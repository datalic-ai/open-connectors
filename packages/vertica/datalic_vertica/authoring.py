"""Query-writing guidance for Vertica, shown to the model that authors a query.

The engine's author prompt is dialect-agnostic; it asks db-core
(:func:`datalic_db_core.authoring_guidance`) for a per-dialect note, and
db-core asks the registered connector for this text. It lives here because
what parses and runs is decided by this connector's guard and ``execute()``.

The text describes structure only (placeholders, no business vocabulary).
"""

from __future__ import annotations

AUTHORING_GUIDANCE = (
    "Dialect: Vertica (PostgreSQL-like SQL). Write ONE read-only SELECT (or WITH "
    "... SELECT); no semicolon-separated batches.\n"
    "- Row limits: LIMIT <n> [OFFSET <m>]. Qualify objects as <schema>.<table>; "
    "identifiers are case-insensitive, \"quoted\" names keep their spelling.\n"
    "- Casts: <expr>::<type>. Dates: DATE_TRUNC('month', <ts>), "
    "TIMESTAMPADD / TIMESTAMPDIFF, CURRENT_DATE, <date> - INTERVAL '7 days'. "
    "Approximate distinct counts: APPROXIMATE_COUNT_DISTINCT(<col>). Sample "
    "standard deviation: STDDEV_SAMP.\n"
    "- Vertica-only clauses (TIMESERIES, LIMIT ... OVER, MATCH) are refused by "
    "the read-only checker — use window functions with ROW_NUMBER() instead.\n"
    "- Refused: meta-functions with side effects (CLOSE_*, PURGE*, DROP_*, "
    "EXPORT_*, SET_*, ANALYZE_*, ...), machine-learning training functions, "
    "<seq>.NEXTVAL / NEXTVAL(), COPY / EXPORT TO, and every write or DDL "
    "statement."
)

__all__ = ["AUTHORING_GUIDANCE"]
