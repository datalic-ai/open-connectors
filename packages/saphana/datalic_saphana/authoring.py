"""Query-writing guidance for SAP HANA, shown to the model that authors a query.

The engine's author prompt is dialect-agnostic; it asks db-core
(:func:`datalic_db_core.authoring_guidance`) for a per-dialect note, and
db-core asks the registered connector for this text. It lives here because
what parses and runs is decided by this connector's guard and ``execute()``.

The text describes structure only (placeholders, no business vocabulary).
"""

from __future__ import annotations

AUTHORING_GUIDANCE = (
    "Dialect: SAP HANA. Write ONE read-only SELECT (or WITH ... SELECT); no "
    "semicolon-separated batches and no SQLScript (DO BEGIN ... END).\n"
    "- Row limits: LIMIT <n> [OFFSET <m>] or SELECT TOP <n>.\n"
    "- Unquoted identifiers are stored UPPER case; a quoted \"name\" is case-exact. "
    "Qualify objects as \"SCHEMA\".\"TABLE\" when outside the default schema.\n"
    "- Constant selects read from DUMMY (SELECT CURRENT_DATE FROM DUMMY).\n"
    "- Dates: ADD_DAYS(<d>, -7), ADD_MONTHS, DAYS_BETWEEN(<a>, <b>), "
    "TO_VARCHAR(<ts>, 'YYYY-MM'), YEAR(<d>), MONTH(<d>). Null handling: IFNULL / "
    "COALESCE. Sample standard deviation: STDDEV_SAMP. String concat: ||.\n"
    "- A trailing WITH HINT (...) is allowed.\n"
    "- Refused: CALL, DO blocks, UPSERT / REPLACE, IMPORT / EXPORT, EXPLAIN PLAN "
    "(it writes the plan table), <seq>.NEXTVAL, and every write or DDL statement."
)

__all__ = ["AUTHORING_GUIDANCE"]
