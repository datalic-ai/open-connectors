"""Query-writing guidance for Exasol, shown to the model that authors a query.

The engine's author prompt is dialect-agnostic; it asks db-core
(:func:`datalic_db_core.authoring_guidance`) for a per-dialect note, and
db-core asks the registered connector for this text. It lives here because
what parses and runs is decided by this connector's guard and ``execute()``.

The text describes structure only (placeholders, no business vocabulary).
"""

from __future__ import annotations

AUTHORING_GUIDANCE = (
    "Dialect: Exasol. Write ONE read-only SELECT (or WITH ... SELECT); no "
    "semicolon-separated batches and no Lua / UDF scripts.\n"
    "- Row limits: LIMIT <n> [OFFSET <m>]; QUALIFY filters on window functions.\n"
    "- Unquoted identifiers are stored UPPER case; a quoted \"name\" is case-exact. "
    "Qualify objects as <SCHEMA>.<TABLE>.\n"
    "- Constant selects may omit FROM or read from DUAL.\n"
    "- Dates: ADD_DAYS(<d>, -7), ADD_MONTHS, DAYS_BETWEEN(<a>, <b>), "
    "TRUNC(<d>, 'MM'), TO_CHAR(<d>, 'YYYY-MM'). Null handling: COALESCE / NVL. "
    "Sample standard deviation: STDDEV_SAMP. String aggregation: GROUP_CONCAT / "
    "LISTAGG.\n"
    "- Refused: IMPORT / EXPORT (also as a subselect), EXECUTE SCRIPT, OPEN SCHEMA, "
    "KILL, FLUSH STATISTICS, PRELOAD, and every write or DDL statement."
)

__all__ = ["AUTHORING_GUIDANCE"]
