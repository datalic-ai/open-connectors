"""DuckDB read-only guard — the dialect half of db-core's AST guard.

db-core's :func:`~datalic_db_core.read_guard.enforce_read_only_sql` parses
the query and refuses anything that is not a single read statement. It
cannot know which *functions* have side effects on DuckDB; that list
lives here, in this connector's own package, so the dialect vocabulary
stays with the dialect.

A read-only DuckDB connection also refuses what a "read" can still do on
DuckDB, using the same rules as the files / lakes connectors
(:mod:`datalic_duckdb.scoped.guard`):

* ``query()`` / ``query_table()`` and the substrait / serialized-SQL
  executors run SQL from a string the tree walk cannot see;
* ``getenv()``, ``duckdb_secrets()``, ``load_aws_credentials()`` read the
  host's environment and credentials;
* file and URL readers (``read_csv``, ``read_parquet``, ``glob``,
  ``iceberg_scan``, ``delta_scan``, ``FROM '<path>'`` …) read arbitrary
  files or reach arbitrary hosts. They are refused unless the connection
  config lists ``file_roots`` — then each path must be a string literal
  inside one of those roots (local folders or ``scheme://bucket/prefix``);
* foreign scanners (``postgres_scan``, ``mysql_query``, ``sqlite_scan``,
  ``http_get`` …) and any table function that is not a known file reader or
  a harmless generator are refused.
"""

from __future__ import annotations

from typing import Iterable

from datalic_db_core.read_guard import (
    ReadOnlyQueryError,
    ReadOnlyStatement,
)

#: sqlglot dialect used to parse queries for this connector.
SQL_DIALECT = "duckdb"

#: Functions refused on a read-only connection, lowercased. A trailing
#: ``.`` refuses a whole package. Added to db-core's generic set
#: (``sleep`` / ``nextval`` / ``setval``).
SIDE_EFFECT_FUNCTIONS: frozenset[str] = frozenset({
    # Sequence state
    "nextval", "setval",
})


#: File-function families a read-only DuckDB connection may use once it
#: allowlists roots: plain files, Iceberg and Delta tables.
FILE_FAMILIES: frozenset[str] = frozenset({"files", "iceberg", "delta"})


def enforce_duckdb_read_only(
    sql: str, *, file_roots: Iterable[str] = (),
) -> ReadOnlyStatement:
    """Refuse ``sql`` unless it is one read-only DuckDB statement.

    ``file_roots`` are the folders / ``scheme://bucket/prefix`` URLs the
    connection may read files from. Empty (the default) means no file or
    URL may be read at all.

    Raises :class:`~datalic_db_core.read_guard.ReadOnlyQueryError`
    (a ``ValueError``) with the reason; returns the parsed statement.
    Raises ``ValueError`` for a malformed root (a configuration error).
    """
    # Imported here: the scoped guard imports this module's vocabulary.
    from datalic_duckdb.scoped.guard import ScopedReadPolicy, enforce_scoped_read
    from datalic_duckdb.scoped.path_scope import PathScope

    policy = ScopedReadPolicy(
        scope=PathScope.from_roots(tuple(file_roots or ())), families=FILE_FAMILIES,
    )
    return enforce_scoped_read(sql, policy)


def raise_if_not_read_only(sql: str, *, file_roots: Iterable[str] = ()) -> None:
    """Access-control form of :func:`enforce_duckdb_read_only`.

    Raises ``ReadOnlyViolationError`` (the canonical read-only error the
    agent treats as non-retriable) with the canonical message; the guard's
    specific reason is logged and chained as ``__cause__``.
    """
    from datalic_db_core.read_only import READ_ONLY_ERROR_MSG, ReadOnlyViolationError

    try:
        enforce_duckdb_read_only(sql, file_roots=file_roots)
    except ReadOnlyQueryError as e:
        raise ReadOnlyViolationError(READ_ONLY_ERROR_MSG) from e


__all__ = [
    "FILE_FAMILIES",
    "SIDE_EFFECT_FUNCTIONS",
    "SQL_DIALECT",
    "enforce_duckdb_read_only",
    "raise_if_not_read_only",
]
