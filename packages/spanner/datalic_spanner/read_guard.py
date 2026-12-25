"""Spanner read-only guard — the dialect half of db-core's AST guard.

db-core's :func:`~datalic_db_core.read_guard.enforce_read_only_sql` parses the
query and refuses anything that is not one read statement (no DML, DDL,
``CALL``, ``SET``, ``SELECT ... INTO`` anywhere, including inside a CTE).
Spanner has two SQL dialects, chosen per database when it is created:

* GoogleSQL — parsed with sqlglot's ``bigquery`` dialect (same family:
  backtick identifiers, ``@param``, ``SAFE_CAST``, ``ARRAY<...>``);
* PostgreSQL interface — parsed with sqlglot's ``postgres`` dialect.

Spanner-specific functions refused on a read-only connection are listed in
:data:`SIDE_EFFECT_FUNCTIONS`: ``GET_NEXT_SEQUENCE_VALUE`` / ``nextval``
advance a sequence (a write, even inside a SELECT), and ``PENDING_COMMIT_TIMESTAMP``
only has meaning in a write.

The connector also runs every user query in a single-use read-only snapshot,
where Spanner itself refuses DML — this guard is the first of the two walls.
"""

from __future__ import annotations

from datalic_db_core.read_guard import (
    ReadOnlyQueryError,
    ReadOnlyStatement,
    enforce_read_only_sql,
)

#: Spanner database dialect → sqlglot dialect.
SQL_DIALECTS: dict[str, str] = {"googlesql": "bigquery", "postgresql": "postgres"}

#: Functions refused on a read-only connection, lowercased (added to db-core's generic set).
SIDE_EFFECT_FUNCTIONS: frozenset[str] = frozenset({
    "get_next_sequence_value",   # GoogleSQL: advances a sequence
    "get_internal_sequence_state",
    "spanner.get_internal_sequence_state",
    "pending_commit_timestamp",  # GoogleSQL: only valid in a write
    "spanner.pending_commit_timestamp",
})


def enforce_spanner_read_only(sql: str, dialect: str = "googlesql") -> ReadOnlyStatement:
    """Refuse ``sql`` unless it is one read-only Spanner statement.

    ``dialect`` is the database's Spanner dialect: ``googlesql`` or
    ``postgresql``. Raises :class:`ReadOnlyQueryError` (a ``ValueError``).
    """
    try:
        sqlglot_dialect = SQL_DIALECTS[dialect]
    except KeyError as e:
        raise ValueError(f"unknown Spanner dialect: {dialect!r}") from e
    return enforce_read_only_sql(sql, dialect=sqlglot_dialect, denied_functions=SIDE_EFFECT_FUNCTIONS)


def raise_if_not_read_only(sql: str, dialect: str = "googlesql") -> None:
    """Access-control form: the canonical ``ReadOnlyViolationError`` with the reason chained."""
    from datalic_db_core.read_only import READ_ONLY_ERROR_MSG, ReadOnlyViolationError

    try:
        enforce_spanner_read_only(sql, dialect=dialect)
    except ReadOnlyQueryError as e:
        raise ReadOnlyViolationError(f"{READ_ONLY_ERROR_MSG} ({e})") from e


__all__ = ["SIDE_EFFECT_FUNCTIONS", "SQL_DIALECTS", "enforce_spanner_read_only", "raise_if_not_read_only"]
