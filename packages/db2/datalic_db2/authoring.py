"""Query-writing guidance for Db2, shown to the model that authors a query.

The engine's author prompt is dialect-agnostic; it asks db-core
(:func:`datalic_db_core.authoring_guidance`) for a per-dialect note, and
db-core asks the registered connector for this text. It lives here because
what parses and runs is decided by this connector's guard and ``execute()``.

The text describes structure only (placeholders, no business vocabulary).
"""

from __future__ import annotations

AUTHORING_GUIDANCE = (
    "Dialect: IBM Db2 (LUW). Write ONE read-only SELECT (or WITH ... SELECT, or "
    "VALUES); no semicolon-separated batches.\n"
    "- Row limits: FETCH FIRST <n> ROWS ONLY; paging: OFFSET <m> ROWS FETCH NEXT "
    "<n> ROWS ONLY. LIMIT is not portable across Db2 levels — avoid it.\n"
    "- Unquoted identifiers are stored UPPER case; a quoted \"name\" is case-exact. "
    "Qualify objects as SCHEMA.TABLE when they are not in the default schema.\n"
    "- Constant selects read from SYSIBM.SYSDUMMY1. Spell special registers with "
    "an underscore (CURRENT_DATE, CURRENT_TIMESTAMP), not CURRENT DATE.\n"
    "- Date arithmetic: use functions (ADD_DAYS(<date>, -7), ADD_MONTHS, "
    "DAYS_BETWEEN, TRUNC_TIMESTAMP(<ts>, 'MM'), VARCHAR_FORMAT(<ts>, 'YYYY-MM')); "
    "labeled durations such as <date> - 7 DAYS are refused by the read-only "
    "checker.\n"
    "- Sample standard deviation is STDDEV_SAMP (bare STDDEV is the population "
    "figure). String concat: ||. Null handling: COALESCE.\n"
    "- An isolation clause (WITH UR) may end the statement.\n"
    "- Refused: INSERT/UPDATE/DELETE/MERGE, DDL, CALL, FINAL/NEW/OLD TABLE "
    "(...) data-change references, NEXT VALUE FOR sequences, DBMS_*/UTL_* modules."
)

__all__ = ["AUTHORING_GUIDANCE"]
