"""SQLite read-only guard — the dialect half of db-core's AST guard.

db-core's :func:`~datalic_db_core.read_guard.enforce_read_only_sql` parses
the query and refuses anything that is not a single read statement. It
cannot know which *functions* have side effects on SQLite; that list
lives here, in this connector's own package, so the dialect vocabulary
stays with the dialect.
"""

from __future__ import annotations

from datalic_db_core.read_guard import (
    ReadOnlyQueryError,
    ReadOnlyStatement,
    enforce_read_only_sql,
)

#: sqlglot dialect used to parse queries for this connector.
SQL_DIALECT = "sqlite"

#: Functions refused on a read-only connection, lowercased. A trailing
#: ``.`` refuses a whole package. Added to db-core's generic set
#: (``sleep`` / ``nextval`` / ``setval``).
SIDE_EFFECT_FUNCTIONS: frozenset[str] = frozenset({
    # Loads native code
    "load_extension",
    # File access from the CLI fileio extension
    "readfile", "writefile", "edit", "lsdir",
    # Replaces the full-text tokenizer (memory-unsafe)
    "fts3_tokenizer",
})


def enforce_sqlite_read_only(sql: str) -> ReadOnlyStatement:
    """Refuse ``sql`` unless it is one read-only SQLite statement.

    Raises :class:`~datalic_db_core.read_guard.ReadOnlyQueryError`
    (a ``ValueError``) with the reason; returns the parsed statement.
    """
    return enforce_read_only_sql(
        sql, dialect=SQL_DIALECT, denied_functions=SIDE_EFFECT_FUNCTIONS,
    )


def raise_if_not_read_only(sql: str) -> None:
    """Access-control form of :func:`enforce_sqlite_read_only`.

    Raises ``ReadOnlyViolationError`` (the canonical read-only error the
    agent treats as non-retriable) with the canonical message; the guard's
    specific reason is logged and chained as ``__cause__``.
    """
    from datalic_db_core.read_only import READ_ONLY_ERROR_MSG, ReadOnlyViolationError

    try:
        enforce_sqlite_read_only(sql)
    except ReadOnlyQueryError as e:
        raise ReadOnlyViolationError(READ_ONLY_ERROR_MSG) from e


__all__ = [
    "SIDE_EFFECT_FUNCTIONS",
    "SQL_DIALECT",
    "enforce_sqlite_read_only",
    "raise_if_not_read_only",
]
