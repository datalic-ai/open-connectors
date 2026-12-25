"""Exasol read-only guard — the dialect half of db-core's AST guard.

db-core's :func:`~datalic_db_core.read_guard.enforce_read_only_sql` parses
the query with sqlglot's ``exasol`` dialect and refuses anything that is
not a single read statement. Exasol's escape hatches out of a SELECT —
``IMPORT`` / ``EXPORT`` (also as an ``IMPORT`` subselect inside ``FROM``),
``EXECUTE SCRIPT``, ``OPEN SCHEMA``, ``KILL``, ``FLUSH STATISTICS``,
``PRELOAD``, ``RECOMPRESS`` — either do not parse as a read or are not
reads at the root, so they are refused: fail closed.

User-defined UDF scripts are called like functions and may do anything
their language allows (including network access); no name list can cover
them, so the README's role setup withholds ``EXECUTE`` on scripts.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass

from datalic_db_core.read_guard import (
    ReadOnlyQueryError,
    ReadOnlyStatement,
    enforce_read_only_sql,
)

logger = logging.getLogger(__name__)

#: sqlglot dialect used to parse queries for this connector.
SQL_DIALECT = "exasol"

#: Functions refused on a read-only connection, lowercased. Added to
#: db-core's generic set (``sleep`` / ``nextval`` / ``setval``).
SIDE_EFFECT_FUNCTIONS: frozenset[str] = frozenset({
    # Script-language container management and session-level side effects
    "exa_toolbox.", "sys.exa_toolbox.",
})


@dataclass(frozen=True)
class ExasolStatement:
    """A query the guard accepted; ``body`` has no trailing ``;``."""

    sql: str
    body: str
    statement: ReadOnlyStatement

    @property
    def has_row_limit(self) -> bool:
        """True when the top-level statement already caps its rows."""
        return self.statement.has_row_limit


def enforce_exasol_read_only(sql: str) -> ExasolStatement:
    """Refuse ``sql`` unless it is one read-only Exasol statement.

    Raises :class:`~datalic_db_core.read_guard.ReadOnlyQueryError`
    (a ``ValueError``) with the reason; returns the accepted statement.
    """
    statement = enforce_read_only_sql(
        sql, dialect=SQL_DIALECT, denied_functions=SIDE_EFFECT_FUNCTIONS,
    )
    body = sql.rstrip()
    while body.endswith(";"):
        body = body[:-1].rstrip()
    return ExasolStatement(sql=sql, body=body, statement=statement)


def raise_if_not_read_only(sql: str) -> None:
    """Access-control form of :func:`enforce_exasol_read_only`.

    Raises ``ReadOnlyViolationError`` (the canonical read-only error the
    agent treats as non-retriable) with the canonical message; the guard's
    specific reason is logged and chained as ``__cause__``.
    """
    from datalic_db_core.read_only import READ_ONLY_ERROR_MSG, ReadOnlyViolationError

    try:
        enforce_exasol_read_only(sql)
    except ReadOnlyQueryError as e:
        raise ReadOnlyViolationError(READ_ONLY_ERROR_MSG) from e


__all__ = [
    "ExasolStatement",
    "SIDE_EFFECT_FUNCTIONS",
    "SQL_DIALECT",
    "enforce_exasol_read_only",
    "raise_if_not_read_only",
]
