"""Firebird read-only guard — the dialect half of db-core's AST guard.

db-core's :func:`~datalic_db_core.read_guard.enforce_read_only_sql` parses
the query and refuses anything that is not a single read statement. sqlglot
has no Firebird dialect, so the query is parsed with sqlglot's generic ANSI
parser and this module adds what that parser cannot know:

* Firebird's legacy row limits — ``SELECT FIRST n SKIP m ...`` and a
  trailing ``ROWS n [TO m]`` — are lifted off before parsing (they only
  choose how many rows come back) and remembered as a row limit.
* Generators (sequences) advance outside transaction control, so even the
  server's read-only transaction does not stop ``GEN_ID(g, 1)`` /
  ``NEXT VALUE FOR g``. Both are refused here.
* ``RDB$SET_CONTEXT`` writes session state; the ``RDB$PROFILER`` package
  writes profiling tables.
* ``EXECUTE BLOCK`` / ``EXECUTE PROCEDURE``, ``UPDATE OR INSERT``,
  ``WITH LOCK`` and anything else the generic parser cannot read are
  refused — fail closed.
"""

from __future__ import annotations

import logging
import re
from dataclasses import dataclass

from datalic_db_core.read_guard import (
    ReadOnlyQueryError,
    ReadOnlyStatement,
    enforce_read_only_sql,
)

logger = logging.getLogger(__name__)

#: sqlglot dialect used to parse queries for this connector (generic ANSI).
SQL_DIALECT = ""

#: Functions refused on a read-only connection, lowercased. A trailing
#: ``.`` refuses a whole package. Added to db-core's generic set
#: (``sleep`` / ``nextval`` / ``setval``).
SIDE_EFFECT_FUNCTIONS: frozenset[str] = frozenset({
    # Generator advance — not undone by rollback, not stopped by READ access
    "gen_id", "nextvaluefor",
    # Session-state writes and profiler sessions
    "rdb$set_context", "rdb$profiler.",
})

_LEADING_LIMIT_RE = re.compile(
    r"\A(\s*SELECT)\s+(?:FIRST\s+\d+\s+)?(?:SKIP\s+\d+\s+)?", re.IGNORECASE,
)
_HAS_LEADING_LIMIT_RE = re.compile(
    r"\A\s*SELECT\s+(?:FIRST\s+\d+\s+(?:SKIP\s+\d+\s+)?|SKIP\s+\d+\s+)", re.IGNORECASE,
)
_TRAILING_ROWS_RE = re.compile(r"\s+ROWS\s+\d+(?:\s+TO\s+\d+)?\s*\Z", re.IGNORECASE)


@dataclass(frozen=True)
class FirebirdStatement:
    """A query the guard accepted.

    ``body`` is the query without a trailing ``;``. ``legacy_limit`` is True
    when the query already caps its rows with ``FIRST`` / ``SKIP`` / ``ROWS``.
    """

    sql: str
    body: str
    legacy_limit: bool
    statement: ReadOnlyStatement

    @property
    def has_row_limit(self) -> bool:
        """True when the top-level statement already caps its rows."""
        return self.legacy_limit or self.statement.has_row_limit


def enforce_firebird_read_only(sql: str) -> FirebirdStatement:
    """Refuse ``sql`` unless it is one read-only Firebird statement.

    Raises :class:`~datalic_db_core.read_guard.ReadOnlyQueryError`
    (a ``ValueError``) with the reason; returns the accepted statement.
    """
    if not isinstance(sql, str):
        enforce_read_only_sql(sql, dialect=SQL_DIALECT)  # raises the typed error
    body = sql.rstrip()
    while body.endswith(";"):
        body = body[:-1].rstrip()
    parse_text = body
    legacy = False
    if _HAS_LEADING_LIMIT_RE.match(parse_text):
        parse_text = _LEADING_LIMIT_RE.sub(r"\1 ", parse_text, count=1)
        legacy = True
    if _TRAILING_ROWS_RE.search(parse_text):
        parse_text = _TRAILING_ROWS_RE.sub("", parse_text)
        legacy = True
    statement = enforce_read_only_sql(
        parse_text, dialect=SQL_DIALECT, denied_functions=SIDE_EFFECT_FUNCTIONS,
    )
    return FirebirdStatement(sql=sql, body=body, legacy_limit=legacy, statement=statement)


def raise_if_not_read_only(sql: str) -> None:
    """Access-control form of :func:`enforce_firebird_read_only`.

    Raises ``ReadOnlyViolationError`` (the canonical read-only error the
    agent treats as non-retriable) with the canonical message; the guard's
    specific reason is logged and chained as ``__cause__``.
    """
    from datalic_db_core.read_only import READ_ONLY_ERROR_MSG, ReadOnlyViolationError

    try:
        enforce_firebird_read_only(sql)
    except ReadOnlyQueryError as e:
        raise ReadOnlyViolationError(READ_ONLY_ERROR_MSG) from e


__all__ = [
    "FirebirdStatement",
    "SIDE_EFFECT_FUNCTIONS",
    "SQL_DIALECT",
    "enforce_firebird_read_only",
    "raise_if_not_read_only",
]
