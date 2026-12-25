"""Informix read-only guard — the dialect half of db-core's AST guard.

db-core's :func:`~datalic_db_core.read_guard.enforce_read_only_sql` parses
the query and refuses anything that is not a single read statement. sqlglot
has no Informix dialect, so the query is parsed with sqlglot's generic ANSI
parser and this module adds what that parser cannot know:

* Informix's projection-clause row limits — ``SELECT SKIP m FIRST n ...``
  / ``SELECT LIMIT n ...`` — are lifted off the front before parsing (they
  only choose how many rows come back) and remembered as a row limit.
* ``SELECT ... INTO TEMP / INTO EXTERNAL / INTO SCRATCH`` (creates a table),
  ``EXECUTE FUNCTION`` / ``EXECUTE PROCEDURE`` and the ``db:table``
  cross-database spelling do not parse with the generic parser and are
  therefore refused — fail closed.
* ``seq.NEXTVAL`` advances a sequence but parses as a column reference, so
  the tree is walked for it.
* Side-effecting functions: the SQL admin API (``task`` / ``admin``),
  ``LOTOFILE`` (writes a file), ``FILETOBLOB`` / ``FILETOCLOB`` (reads a
  server file), Java routines (``sqlj.*``).
"""

from __future__ import annotations

import logging
import re
from dataclasses import dataclass

from sqlglot import expressions as exp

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
    # SQL administration API: runs onmode / onspaces / ... commands
    "task", "admin", "sysadmin.task", "sysadmin.admin",
    # Smart-large-object file transfer: writes / reads files on the server
    "lotofile", "filetoblob", "filetoclob",
    # Java routines and prepared-statement builders
    "sqlj.", "sysbldprepare",
    # Sequence advance spelled as a function call
    "nextvaluefor",
})

# SELECT [SKIP m] [FIRST|LIMIT n] — Informix's projection-clause row limit.
_LEADING_LIMIT_RE = re.compile(
    r"\A(\s*SELECT)\s+(?:SKIP\s+\d+\s+)?(?:(?:FIRST|LIMIT)\s+\d+\s+)?",
    re.IGNORECASE,
)
_HAS_LEADING_LIMIT_RE = re.compile(
    r"\A\s*SELECT\s+(?:SKIP\s+\d+\s+(?:(?:FIRST|LIMIT)\s+\d+\s+)?|(?:FIRST|LIMIT)\s+\d+\s+)",
    re.IGNORECASE,
)


@dataclass(frozen=True)
class InformixStatement:
    """A query the guard accepted.

    ``body`` is the query without a trailing ``;``. ``leading_limit`` is
    True when the query already caps its rows with ``FIRST`` / ``LIMIT``
    (or skips with ``SKIP``) in the projection clause.
    """

    sql: str
    body: str
    leading_limit: bool
    statement: ReadOnlyStatement

    @property
    def has_row_limit(self) -> bool:
        """True when the top-level statement already caps its rows."""
        return self.leading_limit or self.statement.has_row_limit


def _refuse(reason: str, sql: str) -> ReadOnlyQueryError:
    preview = " ".join(sql.split())[:120]
    logger.warning("[read_guard] informix refused: %s | sql=%r", reason, preview)
    return ReadOnlyQueryError(f"Read-only mode: {reason}. Query: {preview}")


def _check_tree_extras(root: exp.Expression, sql: str) -> None:
    for col in root.find_all(exp.Column):
        if col.table and col.name.lower() == "nextval":
            raise _refuse("seq.NEXTVAL advances a sequence", sql)
    # ``db:table`` reaches into another database; the generic parser reads
    # the ``:table`` half as a named bind placeholder. Named binds are never
    # used on this path, so any of them means syntax we did not verify.
    for ph in root.find_all(exp.Placeholder):
        if ph.this:
            raise _refuse("a <database>:<object> reference (or named bind) is not allowed", sql)


def enforce_informix_read_only(sql: str) -> InformixStatement:
    """Refuse ``sql`` unless it is one read-only Informix statement.

    Raises :class:`~datalic_db_core.read_guard.ReadOnlyQueryError`
    (a ``ValueError``) with the reason; returns the accepted statement.
    """
    if not isinstance(sql, str):
        enforce_read_only_sql(sql, dialect=SQL_DIALECT)  # raises the typed error
    body = sql.rstrip()
    while body.endswith(";"):
        body = body[:-1].rstrip()
    leading_limit = bool(_HAS_LEADING_LIMIT_RE.match(body))
    parse_text = _LEADING_LIMIT_RE.sub(r"\1 ", body, count=1) if leading_limit else body
    statement = enforce_read_only_sql(
        parse_text, dialect=SQL_DIALECT, denied_functions=SIDE_EFFECT_FUNCTIONS,
    )
    if statement.kind == "EXPLAIN":
        # Informix plans with SET EXPLAIN, which writes a file on the server.
        raise _refuse("EXPLAIN is not available on a read-only Informix connection", sql)
    if isinstance(statement.root, exp.Expression):
        _check_tree_extras(statement.root, sql)
    return InformixStatement(sql=sql, body=body, leading_limit=leading_limit, statement=statement)


def raise_if_not_read_only(sql: str) -> None:
    """Access-control form of :func:`enforce_informix_read_only`.

    Raises ``ReadOnlyViolationError`` (the canonical read-only error the
    agent treats as non-retriable) with the canonical message; the guard's
    specific reason is logged and chained as ``__cause__``.
    """
    from datalic_db_core.read_only import READ_ONLY_ERROR_MSG, ReadOnlyViolationError

    try:
        enforce_informix_read_only(sql)
    except ReadOnlyQueryError as e:
        raise ReadOnlyViolationError(READ_ONLY_ERROR_MSG) from e


__all__ = [
    "InformixStatement",
    "SIDE_EFFECT_FUNCTIONS",
    "SQL_DIALECT",
    "enforce_informix_read_only",
    "raise_if_not_read_only",
]
