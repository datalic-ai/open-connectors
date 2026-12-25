"""MySQL read-only guard — the dialect half of db-core's AST guard.

db-core's :func:`~datalic_db_core.read_guard.enforce_read_only_sql` parses
the query and refuses anything that is not a single read statement. It
cannot know which *functions* have side effects on MySQL and MariaDB; that list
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
SQL_DIALECT = "mysql"

#: Functions refused on a read-only connection, lowercased. A trailing
#: ``.`` refuses a whole package. Added to db-core's generic set
#: (``sleep`` / ``nextval`` / ``setval``).
SIDE_EFFECT_FUNCTIONS: frozenset[str] = frozenset({
    # Stalls a worker or burns CPU
    "sleep", "benchmark",
    # Named locks — held by the pooled connection after the query returns
    "get_lock", "release_lock", "release_all_locks",
    # Server file system
    "load_file",
    # Replication waits
    "master_pos_wait", "source_pos_wait", "wait_for_executed_gtid_set",
    "wait_until_sql_thread_after_gtids",
})


#: sqlglot dialects the MySQL-wire engines served by this package parse
#: with. StarRocks, Doris and SingleStore have their own grammar (their
#: ``PROPERTIES`` / ``DISTRIBUTED BY`` / ``::`` syntax would not parse as
#: MySQL), the rest parse as MySQL.
ENGINE_SQL_DIALECTS: frozenset[str] = frozenset({
    SQL_DIALECT, "starrocks", "doris", "singlestore",
})


def enforce_mysql_read_only(sql: str, dialect: str = SQL_DIALECT) -> ReadOnlyStatement:
    """Refuse ``sql`` unless it is one read-only MySQL-wire statement.

    ``dialect`` selects the grammar for an engine with its own sqlglot
    dialect (one of :data:`ENGINE_SQL_DIALECTS`); the side-effect function
    list is the same for the whole family. Raises
    :class:`~datalic_db_core.read_guard.ReadOnlyQueryError` (a
    ``ValueError``) with the reason; returns the parsed statement. An
    unknown ``dialect`` raises ``ValueError`` rather than guessing a parser.
    """
    if dialect not in ENGINE_SQL_DIALECTS:
        raise ValueError(f"unknown MySQL-family SQL dialect: {dialect!r}")
    return enforce_read_only_sql(
        sql, dialect=dialect, denied_functions=SIDE_EFFECT_FUNCTIONS,
    )


def raise_if_not_read_only(sql: str, dialect: str = SQL_DIALECT) -> None:
    """Access-control form of :func:`enforce_mysql_read_only`.

    Raises ``ReadOnlyViolationError`` (the canonical read-only error the
    agent treats as non-retriable) with the canonical message; the guard's
    specific reason is logged and chained as ``__cause__``.
    """
    from datalic_db_core.read_only import READ_ONLY_ERROR_MSG, ReadOnlyViolationError

    try:
        enforce_mysql_read_only(sql, dialect=dialect)
    except ReadOnlyQueryError as e:
        raise ReadOnlyViolationError(READ_ONLY_ERROR_MSG) from e


__all__ = [
    "ENGINE_SQL_DIALECTS",
    "SIDE_EFFECT_FUNCTIONS",
    "SQL_DIALECT",
    "enforce_mysql_read_only",
    "raise_if_not_read_only",
]
