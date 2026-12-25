"""SAP HANA read-only guard — the dialect half of db-core's AST guard.

db-core's :func:`~datalic_db_core.read_guard.enforce_read_only_sql` parses
the query and refuses anything that is not a single read statement. sqlglot
has no HANA dialect, so the query is parsed with the closest one (Oracle,
plus ``TOP n``: it reads ``LIMIT``, ``FROM DUMMY`` and double-quoted
identifiers the way HANA does) and this module adds what that parser
cannot know:

* A trailing ``WITH HINT (...)`` only steers the optimizer; it is split
  off before parsing and handed back so the connector keeps it.
* ``seq.NEXTVAL`` advances a sequence but parses as a column reference, so
  the tree is walked for it.
* HANA-only statements — ``DO BEGIN ... END`` anonymous blocks, ``UPSERT``,
  ``REPLACE``, ``CALL``, ``IMPORT`` / ``EXPORT``, ``LOAD`` / ``UNLOAD``,
  ``ALTER SYSTEM`` — do not parse as a read and are refused: fail closed.

HANA scalar and table functions cannot modify data (SQLScript table
functions are read-only by definition); procedures can, and need ``CALL``,
which is refused.
"""

from __future__ import annotations

import logging
import re
from dataclasses import dataclass

from sqlglot import TokenType
from sqlglot import expressions as exp
from sqlglot.dialects.oracle import Oracle

from datalic_db_core.read_guard import (
    ReadOnlyQueryError,
    ReadOnlyStatement,
    enforce_read_only_sql,
)

logger = logging.getLogger(__name__)


class SapHana(Oracle):
    """Oracle's grammar plus ``SELECT TOP n``, which sqlglot 30.41 no longer reads as Oracle."""

    class Tokenizer(Oracle.Tokenizer):
        KEYWORDS = {**Oracle.Tokenizer.KEYWORDS, "TOP": TokenType.TOP}


#: sqlglot dialect used to parse queries for this connector (registered by the class above).
SQL_DIALECT = "saphana"

#: Functions refused on a read-only connection, lowercased. Added to
#: db-core's generic set (``sleep`` / ``nextval`` / ``setval``).
SIDE_EFFECT_FUNCTIONS: frozenset[str] = frozenset({
    "nextvaluefor",
    # SQLScript built-in library procedures spelled as calls
    "sqlscript_sync.", "sys.sqlscript_sync.",
})

_TRAILING_HINT_RE = re.compile(r"\s+WITH\s+HINT\s*\([^()]*\)\s*\Z", re.IGNORECASE)


@dataclass(frozen=True)
class HanaStatement:
    """A query the guard accepted.

    ``body`` is the query without its trailing hint (and without a trailing
    ``;``); ``suffix`` is the hint, re-appended after any paging wrapper.
    """

    sql: str
    body: str
    suffix: str
    statement: ReadOnlyStatement

    @property
    def has_row_limit(self) -> bool:
        """True when the top-level statement already caps its rows (LIMIT / TOP)."""
        return self.statement.has_row_limit


def _refuse(reason: str, sql: str) -> ReadOnlyQueryError:
    preview = " ".join(sql.split())[:120]
    logger.warning("[read_guard] saphana refused: %s | sql=%r", reason, preview)
    return ReadOnlyQueryError(f"Read-only mode: {reason}. Query: {preview}")


def enforce_hana_read_only(sql: str) -> HanaStatement:
    """Refuse ``sql`` unless it is one read-only HANA statement.

    Raises :class:`~datalic_db_core.read_guard.ReadOnlyQueryError`
    (a ``ValueError``) with the reason; returns the accepted statement.
    """
    if not isinstance(sql, str):
        enforce_read_only_sql(sql, dialect=SQL_DIALECT)  # raises the typed error
    body = sql.rstrip()
    while body.endswith(";"):
        body = body[:-1].rstrip()
    suffix = ""
    match = _TRAILING_HINT_RE.search(body)
    if match:
        suffix = " " + " ".join(match.group(0).split())
        body = body[: match.start()]
    statement = enforce_read_only_sql(
        body, dialect=SQL_DIALECT, denied_functions=SIDE_EFFECT_FUNCTIONS,
    )
    if statement.kind == "EXPLAIN":
        # HANA's EXPLAIN PLAN writes rows into EXPLAIN_PLAN_TABLE.
        raise _refuse("EXPLAIN writes the plan table on HANA", sql)
    if isinstance(statement.root, exp.Expression):
        for col in statement.root.find_all(exp.Column):
            if col.table and col.name.lower() == "nextval":
                raise _refuse("seq.NEXTVAL advances a sequence", sql)
    return HanaStatement(sql=sql, body=body, suffix=suffix, statement=statement)


def raise_if_not_read_only(sql: str) -> None:
    """Access-control form of :func:`enforce_hana_read_only`.

    Raises ``ReadOnlyViolationError`` (the canonical read-only error the
    agent treats as non-retriable) with the canonical message; the guard's
    specific reason is logged and chained as ``__cause__``.
    """
    from datalic_db_core.read_only import READ_ONLY_ERROR_MSG, ReadOnlyViolationError

    try:
        enforce_hana_read_only(sql)
    except ReadOnlyQueryError as e:
        raise ReadOnlyViolationError(READ_ONLY_ERROR_MSG) from e


__all__ = [
    "HanaStatement",
    "SIDE_EFFECT_FUNCTIONS",
    "SQL_DIALECT",
    "enforce_hana_read_only",
    "raise_if_not_read_only",
]
