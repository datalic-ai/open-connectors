"""Teradata read-only guard — the dialect half of db-core's AST guard.

db-core's :func:`~datalic_db_core.read_guard.enforce_read_only_sql` parses
the query with sqlglot's ``teradata`` dialect (which also reads the
``SEL`` / ``DEL`` / ``INS`` / ``UPD`` abbreviations) and refuses anything
that is not a single read statement. This module adds:

* A leading ``LOCKING ROW|TABLE|DATABASE|VIEW ... FOR ACCESS`` modifier —
  the usual way Teradata users ask for a non-blocking (dirty) read — is
  lifted off before parsing. Any other locking modifier (``FOR WRITE``,
  ``FOR EXCLUSIVE``) is refused.
* ``SYSLIB.AbortSessions`` is a table/scalar function that logs other
  sessions off; it is refused. Macros (``EXEC``), procedures (``CALL``),
  ``COLLECT STATISTICS``, ``HELP`` and every write are refused because they
  are not reads at the root.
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

#: sqlglot dialect used to parse queries for this connector.
SQL_DIALECT = "teradata"

#: Functions refused on a read-only connection, lowercased. Added to
#: db-core's generic set (``sleep`` / ``nextval`` / ``setval``).
SIDE_EFFECT_FUNCTIONS: frozenset[str] = frozenset({
    # Logs sessions off (PM/API)
    "syslib.abortsessions", "abortsessions",
    # Workload-management writes
    "syslib.tdwmexceptionlog", "tdwmexceptionlog",
})

_ACCESS_LOCK_RE = re.compile(
    r"\A\s*LOCK(?:ING)?\s+(?:ROW|(?:TABLE|DATABASE|VIEW)\s+[\w.\"$#]+)\s+(?:FOR|IN)\s+ACCESS\s+",
    re.IGNORECASE,
)


@dataclass(frozen=True)
class TeradataStatement:
    """A query the guard accepted.

    ``body`` is the query without a trailing ``;`` and without a leading
    ``LOCKING ... FOR ACCESS`` modifier, which is kept in ``prefix`` so a
    paging wrapper can put it back in front.
    """

    sql: str
    prefix: str
    body: str
    statement: ReadOnlyStatement

    @property
    def has_row_limit(self) -> bool:
        """True when the top-level statement already caps its rows (TOP n)."""
        return self.statement.has_row_limit


def enforce_teradata_read_only(sql: str) -> TeradataStatement:
    """Refuse ``sql`` unless it is one read-only Teradata statement.

    Raises :class:`~datalic_db_core.read_guard.ReadOnlyQueryError`
    (a ``ValueError``) with the reason; returns the accepted statement.
    """
    if not isinstance(sql, str):
        enforce_read_only_sql(sql, dialect=SQL_DIALECT)  # raises the typed error
    body = sql.rstrip()
    while body.endswith(";"):
        body = body[:-1].rstrip()
    prefix = ""
    match = _ACCESS_LOCK_RE.match(body)
    if match:
        prefix = " ".join(match.group(0).split()) + " "
        body = body[match.end():]
    statement = enforce_read_only_sql(
        body, dialect=SQL_DIALECT, denied_functions=SIDE_EFFECT_FUNCTIONS,
    )
    return TeradataStatement(sql=sql, prefix=prefix, body=body, statement=statement)


def raise_if_not_read_only(sql: str) -> None:
    """Access-control form of :func:`enforce_teradata_read_only`.

    Raises ``ReadOnlyViolationError`` (the canonical read-only error the
    agent treats as non-retriable) with the canonical message; the guard's
    specific reason is logged and chained as ``__cause__``.
    """
    from datalic_db_core.read_only import READ_ONLY_ERROR_MSG, ReadOnlyViolationError

    try:
        enforce_teradata_read_only(sql)
    except ReadOnlyQueryError as e:
        raise ReadOnlyViolationError(READ_ONLY_ERROR_MSG) from e


__all__ = [
    "SIDE_EFFECT_FUNCTIONS",
    "SQL_DIALECT",
    "TeradataStatement",
    "enforce_teradata_read_only",
    "raise_if_not_read_only",
]
