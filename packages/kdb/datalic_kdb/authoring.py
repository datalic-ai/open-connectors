"""Query-writing guidance for kdb+ (q), shown to the model that authors a query.

The engine's author prompt is dialect-agnostic; it asks db-core
(:func:`datalic_db_core.authoring_guidance`) for a per-dialect note, and
db-core asks the registered connector for this text. It lives here because
the request shape belongs to this connector's ``execute()``.

The text describes structure only (placeholders, no business vocabulary).
"""

from __future__ import annotations

AUTHORING_GUIDANCE = (
    "Write ONE q-sql statement on one line, starting with select or exec:\n"
    "select <col>, <name>:<agg> <col> by <name>:<expr> from <table> where <cond>, <cond>\n"
    "Allowed: column names, plain symbols (`value), numbers and temporal "
    "literals (2026.01.31, 2026.01.31D09:30:00.000), strings, the operators "
    "+ - * % = < > <> , & | ^ # _ ~ $ ( ) [ ], and read-only built-ins such "
    "as count sum avg min max first last med dev sdev wavg xbar distinct "
    "within like in asc desc til lj aj ij.\n"
    "Refused: ';' (several statements), lambdas {...}, '\\' system commands, "
    "'.' namespaces and dotted casts (use `minute$<col> instead of "
    "<col>.minute), file handles (`:path), '@' '!' '?' '/' and adverb "
    "apostrophes, and any built-in that writes, evaluates text or does IO "
    "(set, get, value, eval, upsert, insert, update, delete, xasc, hopen, "
    "system, read0, save). Write where phrases with commas, not 'and' chains "
    "of assignments; name a column only in the select/by phrase.\n"
    "Example: select <agg_name>:avg <numeric_col> by <name>:<n> xbar <time_col> "
    "from <table> where <sym_col>=`<value>, <time_col> within <t0> <t1>"
)

__all__ = ["AUTHORING_GUIDANCE"]
