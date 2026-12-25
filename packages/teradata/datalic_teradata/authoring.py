"""Query-writing guidance for Teradata, shown to the model that authors a query.

The engine's author prompt is dialect-agnostic; it asks db-core
(:func:`datalic_db_core.authoring_guidance`) for a per-dialect note, and
db-core asks the registered connector for this text. It lives here because
what parses and runs is decided by this connector's guard and ``execute()``.

The text describes structure only (placeholders, no business vocabulary).
"""

from __future__ import annotations

AUTHORING_GUIDANCE = (
    "Dialect: Teradata Vantage. Write ONE read-only SELECT (SEL is accepted); no "
    "semicolon-separated batches.\n"
    "- Row limits: SELECT TOP <n> ... (no LIMIT / OFFSET). For paging or "
    "top-per-group use QUALIFY ROW_NUMBER() OVER (PARTITION BY ... ORDER BY ...) "
    "<= <n>. SAMPLE <n> returns a random subset.\n"
    "- Qualify objects as <database>.<table>; a database plays the role of a schema. "
    "Names are case-insensitive.\n"
    "- A derived table (subquery in FROM) may not contain ORDER BY.\n"
    "- Dates: CURRENT_DATE, <date> - INTERVAL '7' DAY, ADD_MONTHS(<d>, <n>), "
    "EXTRACT(YEAR FROM <d>), TRUNC(<d>, 'MM'), CAST(<d> AS FORMAT 'YYYY-MM'). Null "
    "handling: COALESCE / ZEROIFNULL. Sample standard deviation: STDDEV_SAMP.\n"
    "- LOCKING ROW FOR ACCESS may precede the SELECT for a non-blocking read.\n"
    "- Refused: EXEC (macros), CALL, HELP, COLLECT STATISTICS, other LOCKING modes, "
    "SYSLIB.AbortSessions, and every write or DDL statement."
)

__all__ = ["AUTHORING_GUIDANCE"]
