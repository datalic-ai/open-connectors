"""Query-writing guidance for Firebird, shown to the model that authors a query.

The engine's author prompt is dialect-agnostic; it asks db-core
(:func:`datalic_db_core.authoring_guidance`) for a per-dialect note, and
db-core asks the registered connector for this text. It lives here because
what parses and runs is decided by this connector's guard and ``execute()``.

The text describes structure only (placeholders, no business vocabulary).
"""

from __future__ import annotations

AUTHORING_GUIDANCE = (
    "Dialect: Firebird 3+. Write ONE read-only SELECT (or WITH ... SELECT); no "
    "semicolon-separated batches.\n"
    "- Row limits: FETCH FIRST <n> ROWS ONLY; paging: OFFSET <m> ROWS FETCH NEXT "
    "<n> ROWS ONLY (SELECT FIRST <n> SKIP <m> and ROWS <n> also work at the top "
    "level). There is no LIMIT.\n"
    "- There are no schemas: name tables directly. Unquoted identifiers are "
    "stored UPPER case; a quoted \"name\" is case-exact.\n"
    "- Constant selects read from RDB$DATABASE.\n"
    "- Dates: CURRENT_DATE, CURRENT_TIMESTAMP, DATEADD(-7 DAY TO <date>), "
    "DATEDIFF(DAY FROM <a> TO <b>), EXTRACT(YEAR FROM <d>). Sample standard "
    "deviation: STDDEV_SAMP (Firebird 4+). Null handling: COALESCE. "
    "String concat: ||.\n"
    "- Refused: GEN_ID and NEXT VALUE FOR (they advance generators), "
    "RDB$SET_CONTEXT, EXECUTE BLOCK / EXECUTE PROCEDURE, WITH LOCK, and every "
    "write or DDL statement."
)

__all__ = ["AUTHORING_GUIDANCE"]
