"""Druid read-only guard — the dialect half of db-core's AST guard.

db-core's :func:`~datalic_db_core.read_guard.enforce_read_only_sql` parses
the query (sqlglot ``druid`` dialect) and refuses anything that is not a
single read statement — which already covers Druid's ingestion statements
``INSERT INTO ... PARTITIONED BY`` and ``REPLACE INTO ... OVERWRITE``.

What it cannot know is that a Druid ``SELECT`` can reach outside the
cluster: the ``EXTERN(...)`` table function and the ``http`` / ``s3`` /
``localfiles`` / ``inline`` input-source table functions make the broker
fetch arbitrary URLs or read files on its own disk. A read-only analytics
connection must never become a server-side request forger, so those are
refused here.
"""

from __future__ import annotations

from datalic_db_core.read_guard import (
    ReadOnlyQueryError,
    ReadOnlyStatement,
    enforce_read_only_sql,
)

#: sqlglot dialect used to parse queries for this connector.
SQL_DIALECT = "druid"

#: Functions refused on a read-only connection, lowercased. Added to
#: db-core's generic set (``sleep`` / ``nextval`` / ``setval``).
SIDE_EFFECT_FUNCTIONS: frozenset[str] = frozenset({
    # External-data table functions: the server fetches a URL / reads a
    # file / object store on the caller's behalf (SSRF, local file read).
    "extern",
    "http",
    "s3",
    "localfiles",
    "inline",
    "google",
    "azure",
    "hdfs",
})


def enforce_druid_read_only(sql: str) -> ReadOnlyStatement:
    """Refuse ``sql`` unless it is one read-only Druid SQL statement.

    Raises :class:`~datalic_db_core.read_guard.ReadOnlyQueryError`
    (a ``ValueError``) with the reason; returns the parsed statement.
    """
    return enforce_read_only_sql(
        sql, dialect=SQL_DIALECT, denied_functions=SIDE_EFFECT_FUNCTIONS,
    )


def raise_if_not_read_only(sql: str) -> None:
    """Access-control form of :func:`enforce_druid_read_only`.

    Raises ``ReadOnlyViolationError`` (the canonical read-only error the
    agent treats as non-retriable) with the canonical message; the guard's
    specific reason is logged and chained as ``__cause__``.
    """
    from datalic_db_core.read_only import READ_ONLY_ERROR_MSG, ReadOnlyViolationError

    try:
        enforce_druid_read_only(sql)
    except ReadOnlyQueryError as e:
        raise ReadOnlyViolationError(READ_ONLY_ERROR_MSG) from e


__all__ = [
    "SIDE_EFFECT_FUNCTIONS",
    "SQL_DIALECT",
    "enforce_druid_read_only",
    "raise_if_not_read_only",
]
