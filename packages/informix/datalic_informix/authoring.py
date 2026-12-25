"""Query-writing guidance for Informix, shown to the model that authors a query.

The engine's author prompt is dialect-agnostic; it asks db-core
(:func:`datalic_db_core.authoring_guidance`) for a per-dialect note, and
db-core asks the registered connector for this text. It lives here because
what parses and runs is decided by this connector's guard and ``execute()``.

The text describes structure only (placeholders, no business vocabulary).
"""

from __future__ import annotations

AUTHORING_GUIDANCE = (
    "Dialect: IBM Informix. Write ONE read-only SELECT; no semicolon-separated "
    "batches.\n"
    "- Row limits go in the projection clause, right after SELECT: "
    "SELECT FIRST <n> ... or SELECT SKIP <m> FIRST <n> ... — there is no trailing "
    "LIMIT / FETCH FIRST.\n"
    "- Unquoted identifiers are stored lower case. A table's schema is its owner: "
    "<owner>.<table>. Cross-database references (<db>:<table>) are refused.\n"
    "- Constant selects read from systables WHERE tabid = 1.\n"
    "- Dates: TODAY, CURRENT, MDY(<m>, <d>, <y>), YEAR(<d>), MONTH(<d>), "
    "<date> - <n> (days), TO_CHAR(<d>, '%Y-%m'). Null handling: NVL. "
    "Standard deviation: STDEV. String concat: ||.\n"
    "- Refused: INTO TEMP / INTO EXTERNAL, EXECUTE FUNCTION / PROCEDURE, "
    "<seq>.NEXTVAL, the SQL admin API (task / admin), LOTOFILE / FILETOBLOB / "
    "FILETOCLOB, and every write or DDL statement."
)

__all__ = ["AUTHORING_GUIDANCE"]
