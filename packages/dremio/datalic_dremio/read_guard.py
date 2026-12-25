"""Dremio read-only guard — the dialect half of db-core's AST guard.

db-core's :func:`~datalic_db_core.read_guard.enforce_read_only_sql` parses
the query (sqlglot ``dremio`` dialect) and refuses anything that is not a
single read statement. That covers Dremio's write and admin surface:
CTAS, DML on Iceberg tables, ``COPY INTO``, ``OPTIMIZE`` / ``VACUUM`` /
``ROLLBACK TABLE``, ``ALTER PDS ... REFRESH METADATA``, view / space /
folder DDL, ``GRANT``, ``ALTER SESSION SET`` and ``USE``.

What it cannot know is that a Dremio ``SELECT`` can carry a write to
another system: ``TABLE(<source>.EXTERNAL_QUERY('<native sql>'))`` ships
raw SQL to the underlying relational source verbatim, so
``EXTERNAL_QUERY('DELETE FROM t')`` would run the DELETE on that
database. It is refused here.

Any Dremio syntax the installed sqlglot cannot parse is refused (fail
closed) by db-core; newer sqlglot releases parse more of it.
"""

from __future__ import annotations

from datalic_db_core.read_guard import (
    ReadOnlyQueryError,
    ReadOnlyStatement,
    enforce_read_only_sql,
)

#: sqlglot dialect used to parse queries for this connector.
SQL_DIALECT = "dremio"

#: Functions refused on a read-only connection, lowercased. Added to
#: db-core's generic set (``sleep`` / ``nextval`` / ``setval``). A
#: source-qualified call (``pg.external_query``) matches its bare entry.
SIDE_EFFECT_FUNCTIONS: frozenset[str] = frozenset({
    # Raw native SQL pushed verbatim to the underlying source.
    "external_query",
})


def enforce_dremio_read_only(sql: str) -> ReadOnlyStatement:
    """Refuse ``sql`` unless it is one read-only Dremio SQL statement.

    Raises :class:`~datalic_db_core.read_guard.ReadOnlyQueryError`
    (a ``ValueError``) with the reason; returns the parsed statement.
    """
    return enforce_read_only_sql(
        sql, dialect=SQL_DIALECT, denied_functions=SIDE_EFFECT_FUNCTIONS,
    )


def raise_if_not_read_only(sql: str) -> None:
    """Access-control form of :func:`enforce_dremio_read_only`.

    Raises ``ReadOnlyViolationError`` (the canonical read-only error the
    agent treats as non-retriable) with the canonical message; the guard's
    specific reason is logged and chained as ``__cause__``.
    """
    from datalic_db_core.read_only import READ_ONLY_ERROR_MSG, ReadOnlyViolationError

    try:
        enforce_dremio_read_only(sql)
    except ReadOnlyQueryError as e:
        raise ReadOnlyViolationError(READ_ONLY_ERROR_MSG) from e


__all__ = [
    "SIDE_EFFECT_FUNCTIONS",
    "SQL_DIALECT",
    "enforce_dremio_read_only",
    "raise_if_not_read_only",
]
