"""Pinot read-only guard — the dialect half of db-core's AST guard.

sqlglot has no Pinot dialect. Pinot's SQL front end is Apache Calcite with
double-quoted identifiers and ANSI-shaped SELECTs, so the generic ANSI
parser (``""``) is the closest fit: it parses Pinot reads — including
``DISTINCTCOUNT``, ``PERCENTILETDIGEST``, ``DATETRUNC``, ``JSON_MATCH`` and
both ``LIMIT n OFFSET m`` / ``LIMIT m, n`` — and refuses everything else.

On top of db-core's structural checks, Pinot needs three of its own, all
checked on the token stream (so string literals and comments never
trigger them) and all fail closed:

* ``SET <option> = <value>`` statements. Pinot accepts query options as
  ``SET`` prefixes (``SET useMultistageEngine=true; SELECT ...``); options
  change resource limits and engines, so the connector sets them itself.
* ``OPTION(...)`` suffixes — the older query-option syntax, same reason.
* ``INSERT INTO ... FROM FILE`` — Pinot's minion-backed ingestion.

The function denylist adds ``groovy``: Pinot's Groovy transform function
evaluates an arbitrary script on the server.
"""

from __future__ import annotations

import sqlglot
from sqlglot.tokens import TokenType

from datalic_db_core.read_guard import (
    ReadOnlyQueryError,
    ReadOnlyStatement,
    enforce_read_only_sql,
)

#: sqlglot dialect used to parse queries for this connector (generic ANSI).
SQL_DIALECT = ""

#: Functions refused on a read-only connection, lowercased. Added to
#: db-core's generic set (``sleep`` / ``nextval`` / ``setval``).
SIDE_EFFECT_FUNCTIONS: frozenset[str] = frozenset({
    # Evaluates an arbitrary Groovy script on the broker/server.
    "groovy",
})


def _pinot_token_checks(sql: str) -> None:
    """Refuse Pinot query-option and ingestion syntax (token-level)."""
    try:
        tokens = sqlglot.tokenize(sql)
    except (sqlglot.errors.TokenError, ValueError) as e:
        raise ReadOnlyQueryError(
            f"Read-only mode: the query could not be tokenized, so it cannot be "
            f"verified as read-only ({e})"
        ) from e
    words = [
        (t.token_type, t.text.upper())
        for t in tokens
    ]
    for i, (tt, text) in enumerate(words):
        if tt == TokenType.SET or (tt == TokenType.VAR and text == "SET"):
            raise ReadOnlyQueryError(
                "Read-only mode: Pinot SET query options are not allowed "
                "(the connector sets query options itself)"
            )
        nxt = words[i + 1] if i + 1 < len(words) else None
        if text == "OPTION" and nxt and nxt[0] == TokenType.L_PAREN:
            raise ReadOnlyQueryError(
                "Read-only mode: Pinot OPTION(...) query options are not allowed"
            )
        if tt == TokenType.FROM and nxt and nxt[1] == "FILE":
            raise ReadOnlyQueryError(
                "Read-only mode: INSERT ... FROM FILE ingestion is not allowed"
            )


def enforce_pinot_read_only(sql: str) -> ReadOnlyStatement:
    """Refuse ``sql`` unless it is one read-only Pinot SQL statement.

    Raises :class:`~datalic_db_core.read_guard.ReadOnlyQueryError`
    (a ``ValueError``) with the reason; returns the parsed statement.
    """
    if isinstance(sql, str) and sql.strip():
        _pinot_token_checks(sql)
    return enforce_read_only_sql(
        sql, dialect=SQL_DIALECT, denied_functions=SIDE_EFFECT_FUNCTIONS,
    )


def raise_if_not_read_only(sql: str) -> None:
    """Access-control form of :func:`enforce_pinot_read_only`.

    Raises ``ReadOnlyViolationError`` (the canonical read-only error the
    agent treats as non-retriable) with the canonical message; the guard's
    specific reason is chained as ``__cause__``.
    """
    from datalic_db_core.read_only import READ_ONLY_ERROR_MSG, ReadOnlyViolationError

    try:
        enforce_pinot_read_only(sql)
    except ReadOnlyQueryError as e:
        raise ReadOnlyViolationError(READ_ONLY_ERROR_MSG) from e


__all__ = [
    "SIDE_EFFECT_FUNCTIONS",
    "SQL_DIALECT",
    "enforce_pinot_read_only",
    "raise_if_not_read_only",
]
